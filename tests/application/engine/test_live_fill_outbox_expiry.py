"""Verify live fill booking and restart across a same-shard outbox expiry."""

import asyncio
from datetime import UTC
from datetime import datetime
from unittest.mock import AsyncMock
from unittest.mock import Mock

import pytest

from snapper.application.engine.service import TradingEngineService
from snapper.application.trade.command_request import parse_shard_key
from snapper.core.types import ExchangeEnum
from snapper.data.repository import PairedLegOrderScope
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import VenueEventRow
from snapper.messaging.schemas.data import ExecutionData
from tests.application.engine import test_order_resolution_live_fill_alias as fixtures
from tests.application.trade.test_outbox import _make_cmd_row
from tests.helpers.candle_repair import BTC
from tests.helpers.candle_repair import ETH
from tests.helpers.candle_repair import seed_instrument

alias_repo = fixtures.alias_repo


@pytest.mark.parametrize("expire_sibling", [False, True], ids=["solo-fill", "same-shard-expiry"])
async def test_live_fill_and_checkpoint_survive_outbox_expiry(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    expire_sibling: bool,
) -> None:
    """Keep booking and recovery in step with the live and shadow quantities.

    Given: One durable Kraken fill and a paused alias lookup after ingress.
    When: The lookup resumes with or without a sibling outbox expiry on its shard.
    Then: Both positions and the checkpoint include the fill once, including after redelivery.
    """
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    (durable_fill,) = await alias_repo.get_venue_events_after(shard_key, 0)
    publication = fixtures.trader_fixtures.fill("E1")
    fill_paused = asyncio.Event()
    resume_fill = asyncio.Event()
    read_aliases = alias_repo.get_fill_venue_events_for_order_identity

    async def pause_lookup(
        client_order_id: str,
        wallet_public_id: str,
        mode: str,
        exchange: str,
        exchange_order_id: str | None,
    ) -> list[VenueEventRow]:
        """Pause intake before its real durable alias query."""
        fill_paused.set()
        await resume_fill.wait()
        return await read_aliases(
            client_order_id, wallet_public_id, mode, exchange, exchange_order_id
        )

    with monkeypatch.context() as scoped:
        scoped.setattr(alias_repo, "get_fill_venue_events_for_order_identity", pause_lookup)
        async with asyncio.timeout(5), asyncio.TaskGroup() as tasks:
            tasks.create_task(coord._handle_execution_fill(fixtures._TOPIC, publication))
            await fill_paused.wait()
            if expire_sibling:
                expired = _make_cmd_row("cmd-exp")
                expired.update(
                    {
                        "status": "expired",
                        "client_order_id": "cid-exp",
                        "shard_key": shard_key,
                        "instrument": "BTC-USD",
                        "exchange": "kraken",
                        "mode": "live",
                        "wallet_public_id": fixtures.WALLET,
                    }
                )
                await coord._on_command_expired(expired)
            resume_fill.set()

    assert live.position_qty == 1.0
    guard = fixtures.trader_fixtures.guard_of(coord)
    assert await guard.booked_exec_keys(fixtures._KEY) == {"E1"}
    checkpoint = await alias_repo.get_checkpoint(shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == durable_fill["id"]
    assert (
        coord.trade_service.get_position(shard_key).position_qty,
        checkpoint["position_qty"],
    ) == (
        1.0,
        1.0,
    )

    restored, restored_engine = fixtures._wire_live_handler(monkeypatch, alias_repo)
    delta = await restored._load_checkpoint_delta_events(checkpoint, shard_key)
    assert delta == []
    restored._restore_trade_service_from_checkpoint(checkpoint, shard_key, delta)
    restored._restore_engine_from_shard(restored_engine, shard_key, restored_engine.instrument)
    await restored._handle_execution_fill(fixtures._TOPIC, fixtures.trader_fixtures.fill("T1"))

    assert restored_engine.position_qty == 1.0
    assert restored.trade_service.get_position(shard_key).position_qty == 1.0
    assert await fixtures.trader_fixtures.guard_of(restored).booked_exec_keys(fixtures._KEY) == {
        "E1"
    }


async def test_live_fill_keeps_durable_witness_id_and_folds_dust_synchronously(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Keep durable witness IDs separate from private shadow sequence across dust cycles.

    Given: A shard holding superseded margin dust and one durable Kraken Spot fill.
    When: A sibling outbox expiry fires while the post-dust cycle sync awaits.
    Then: The fill stays folded in shadow, DB projection receives the durable row id,
        and the checkpoint watermark stores that durable id.
    """
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    (durable_fill,) = await alias_repo.get_venue_events_after(shard_key, 0)
    monkeypatch.setattr(
        alias_repo,
        "get_fill_financing",
        AsyncMock(return_value={durable_fill["id"]: "spot"}),
    )
    shard = coord.trade_service._get_or_create_shard(shard_key)
    shard.position.position_qty = 1e-8
    shard.position.entry_price = 100.0
    shard.pool_spot_financing = "margin"
    live.portfolio.position_qty = 0.0
    seen_leg_ids: list[int] = []
    orig_project = coord._project_paired_execution_leg_fill

    async def capture_project(fill: ExecutionData, venue_event: VenueEventRow) -> None:
        """Record the witness id passed to the DB paired-leg projection."""
        seen_leg_ids.append(venue_event["id"])
        await orig_project(fill, venue_event)

    orig_cycle = coord._sync_position_cycle_on_fill
    fired = False

    async def expire_during_cycle(
        engine: TradingEngineService, old_qty: float, new_qty: float, fill: ExecutionData
    ) -> None:
        """Fire a same-shard expiry during the first awaited cycle write."""
        nonlocal fired
        if not fired:
            fired = True
            expired = _make_cmd_row("cmd-dust-exp")
            expired.update(
                {
                    "status": "expired",
                    "client_order_id": "cid-dust-exp",
                    "shard_key": shard_key,
                    "instrument": "BTC-USD",
                    "exchange": "kraken",
                    "mode": "live",
                    "wallet_public_id": fixtures.WALLET,
                }
            )
            await coord._on_command_expired(expired)
        await orig_cycle(engine, old_qty, new_qty, fill)

    monkeypatch.setattr(coord, "_project_paired_execution_leg_fill", capture_project)
    monkeypatch.setattr(coord, "_sync_position_cycle_on_fill", expire_during_cycle)
    await coord._handle_execution_fill(fixtures._TOPIC, fixtures.trader_fixtures.fill("E1"))

    assert seen_leg_ids == [durable_fill["id"]]
    assert coord.trade_service.get_position(shard_key).position_qty == 1.0
    checkpoint = await alias_repo.get_checkpoint(shard_key, datetime.now(UTC))
    assert checkpoint is not None
    assert checkpoint["last_venue_event_id"] == durable_fill["id"]
    assert checkpoint["position_qty"] == 1.0


async def test_shadow_divergence_and_post_await_failure_isolate_one_shard(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Quarantine a diverged or post-await failed shard without blocking a healthy sibling.

    Given: A diverged live fill on BTC-USD alongside a healthy ETH-USD sibling shard.
    When: Shadow folding skips on BTC-USD and a watermark await encounters quarantine.
    Then: BTC-USD drops its booking, watermark, and checkpoint while ETH-USD commits cleanly.
    """
    await seed_instrument(alias_repo, BTC, "BTC-USD", None)
    await seed_instrument(alias_repo, ETH, "ETH-USD", None)
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    assert coord.trade_service.last_venue_event_id("unseen.shard") == 0
    assert coord.trade_service.next_synthetic_event_id("unseen.shard") == 1
    await fixtures._record_native_fill(alias_repo, live, 1)
    publication = fixtures.trader_fixtures.fill("E1")
    sibling_shard = f"kraken.ETH-USD.live.w{fixtures.WALLET[-12:]}"
    coord._unbooked_fills[shard_key] = [
        {
            "wallet_public_id": fixtures.WALLET,
            "exchange": ExchangeEnum.KRAKEN,
            "client_order_id": publication.client_order_id,
            "exec_key": "E1",
            "quantity": 1.0,
            "shard_key": shard_key,
            "booked_at": datetime.now(UTC),
        },
        {
            "wallet_public_id": fixtures.WALLET,
            "exchange": ExchangeEnum.KRAKEN,
            "client_order_id": "cid-other",
            "exec_key": "E-other",
            "quantity": 0.5,
            "shard_key": shard_key,
            "booked_at": datetime.now(UTC),
        },
    ]
    live_event: VenueEventRow = {
        **coord._live_fill_event(publication, live),
        "exec_id": "E1",
        "trade_id": "T1",
    }
    coord.trade_service.apply_venue_event(
        {
            **live_event,
            "id": coord.trade_service.next_synthetic_event_id(shard_key),
        }
    )
    await coord._sync_fill_to_trade_service(publication, live, live_event, 0.0)
    assert await coord._commit_checkpoint(shard_key) is None
    assert await coord._commit_checkpoint(sibling_shard) is not None
    coord._unbooked_fills.pop(shard_key, None)
    coord._failed_recovery_shard_prefixes.clear()
    coord._failed_recovery_identities.clear()
    await coord._sync_fill_to_trade_service(publication, live, live_event, 0.0)
    assert shard_key not in coord._unbooked_fills
    assert await coord._commit_checkpoint(shard_key) is None


async def test_post_await_quarantine_refuses_checkpoint_and_watermark(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
) -> None:
    """Refuse checkpoint and watermark commits when quarantine arrives during await.

    Given: A paper fill whose cycle sync awaits and a live fill whose watermark lookup awaits.
    When: Each shard becomes quarantined before its awaited call returns.
    Then: Neither checkpoint nor durable watermark advances and order-guard resolution skips.
    """
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    publication = fixtures.trader_fixtures.fill("E1")
    non_live_eng = fixtures.trader_fixtures.engine()
    non_live_eng.exchange = ExchangeEnum.PAPER
    monkeypatch.setattr(coord, "_resolve_live_fill_aliases", AsyncMock(return_value="E-paper"))
    persist_paper = AsyncMock()
    monkeypatch.setattr(coord, "_persist_checkpoint", persist_paper)

    async def fail_paper_cycle(
        engine: TradingEngineService, old_qty: float, new_qty: float, fill: ExecutionData
    ) -> None:
        """Quarantine the paper shard while cycle sync awaits."""
        parsed = parse_shard_key(engine._shard_key)
        assert parsed is not None
        coord._failed_recovery_shard_prefixes.add(parsed[:4])

    monkeypatch.setattr(coord, "_sync_position_cycle_on_fill", fail_paper_cycle)
    paper_event: VenueEventRow = {
        **coord._live_fill_event(publication, non_live_eng),
        "mode": "paper",
        "exchange": ExchangeEnum.PAPER,
        "exec_id": "E-paper",
        "trade_id": "T-paper",
    }
    non_live_eng.position_qty = publication.last_size
    await coord._sync_fill_to_trade_service(publication, non_live_eng, paper_event, 0.0)
    assert coord._refuse_failed_recovery_shard(non_live_eng._shard_key)
    assert not coord._fill_scope_diverged(non_live_eng._shard_key)
    persist_paper.assert_not_awaited()
    coord._failed_recovery_shard_prefixes.clear()
    coord._failed_recovery_identities.clear()

    live_event: VenueEventRow = {
        **coord._live_fill_event(publication, live),
        "exec_id": "E1",
        "trade_id": "T1",
    }
    resolve_guard = AsyncMock()
    monkeypatch.setattr(coord, "_resolve_order_guard", resolve_guard)
    orig_lookup = alias_repo.get_consumed_fill_venue_event_id

    async def fail_during_watermark(
        *,
        shard_key: str,
        client_order_id: str,
        exec_id: str,
        cum_fill_size: float | None = None,
    ) -> int | None:
        """Quarantine the shard while watermark resolution awaits."""
        coord._failed_recovery_shard_prefixes.add(
            ("kraken", "BTC-USD", "live", fixtures.WALLET[-12:])
        )
        return await orig_lookup(
            shard_key=shard_key,
            client_order_id=client_order_id,
            exec_id=exec_id,
            cum_fill_size=cum_fill_size,
        )

    monkeypatch.setattr(alias_repo, "get_consumed_fill_venue_event_id", fail_during_watermark)
    assert await coord._commit_checkpoint(shard_key, consumed_fill=publication) is None
    assert coord._consumed_venue_event_watermarks.get(shard_key, 0) == 0
    await coord._record_applied_fill(publication, live, live_event, None, 0.0)
    resolve_guard.assert_not_awaited()


@pytest.mark.parametrize("case", ["E1", "E2", "control", "mismatch", "financing", "raised"])
async def test_quarantine_isolates_diverged_raised_and_redelivered_fills(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    case: str,
) -> None:
    """Contain shadow mismatch, financing errors, and quarantined redeliveries to one shard.

    Given: A live BTC-USD shard alongside a healthy ETH-USD sibling shard, seeded with
        either prior quarantine, pre-existing shadow quantity mismatch, or financing conflict,
    When: A live fill or redelivery arrives and checkpoint commits are attempted,
    Then: Diverged or raised folds drop pending bookings and quarantine only BTC-USD,
        global certification stays clear, and ETH-USD commits cleanly.
    """
    await seed_instrument(alias_repo, BTC, "BTC-USD", None)
    await seed_instrument(alias_repo, ETH, "ETH-USD", None)
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    if case == "E2":
        await fixtures._record_native_fill(alias_repo, live, 2)
    publication = fixtures.trader_fixtures.fill("E1")
    sibling = f"kraken.ETH-USD.live.w{fixtures.WALLET[-12:]}"
    if case in {"E1", "E2"}:
        event: VenueEventRow = {
            **coord._live_fill_event(publication, live),
            "exec_id": "E1",
            "trade_id": "T1",
        }
        coord.trade_service.apply_venue_event(
            {**event, "id": coord.trade_service.next_synthetic_event_id(shard_key)}
        )
        await coord._sync_fill_to_trade_service(publication, live, event, 0.0)
    if case == "raised":
        monkeypatch.setattr(
            coord.trade_service, "apply_venue_event", Mock(side_effect=ValueError("invalid fold"))
        )
    if case in {"mismatch", "financing"}:
        shadow = coord.trade_service._get_or_create_shard(shard_key)
        shadow.position.position_qty = 0.25
        shadow.position.entry_price = 100.0
    if case == "financing":
        (witness,) = await alias_repo.get_venue_events_after(shard_key, 0)
        monkeypatch.setattr(
            alias_repo, "get_fill_financing", AsyncMock(return_value={witness["id"]: "spot"})
        )
        shadow.pool_spot_financing = "margin"
    incoming = (
        fixtures.trader_fixtures.fill("T2").model_copy(update={"size": 2.0, "sequence_id": 2})
        if case == "E2"
        else publication
    )
    await coord._handle_execution_fill(fixtures._TOPIC, incoming)
    assert not coord._recovery_certification_failed
    assert await coord._commit_checkpoint(sibling) is not None
    if case == "control":
        cp = await alias_repo.get_checkpoint(shard_key, datetime.now(UTC))
        assert cp is not None and cp["position_qty"] == live.position_qty == 1.0
    else:
        assert coord._refuse_failed_recovery_shard(shard_key)
        assert coord._unbooked_fills.get(shard_key, []) == []
        assert await coord._commit_checkpoint(shard_key) is None
        assert await fixtures.trader_fixtures.guard_of(coord).booked_exec_keys(fixtures._KEY) == (
            set()
        )


@pytest.mark.parametrize("foreign", ["wallet_public_id", "exchange", "cid-control"])
async def test_quarantine_cleanup_preserves_foreign_scoped_pending_bookings(
    monkeypatch: pytest.MonkeyPatch,
    alias_repo: SQLAlchemyRepository,
    foreign: str,
) -> None:
    """Drop only the exact (wallet, exchange, client_order_id, exec_key) pending booking.

    Given: A shard holding both the diverging live booking and a sibling row differing
        by wallet, exchange, or client order id,
    When: _sync_fill_to_trade_service triggers _quarantine_diverged_live_fill,
    Then: Only the matching scoped booking is removed while the foreign row survives.
    """
    await seed_instrument(alias_repo, BTC, "BTC-USD", None)
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    shard_key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1)
    publication = fixtures.trader_fixtures.fill("E1")
    event: VenueEventRow = {
        **coord._live_fill_event(publication, live),
        "exec_id": "E1",
        "trade_id": "T1",
    }
    mine = fixtures.booked_row("cid-1", "E1", 1.0)
    mine["wallet_public_id"] = fixtures.WALLET
    mine["exchange"] = ExchangeEnum.KRAKEN
    mine["shard_key"] = shard_key
    other = mine.copy()
    other["exec_key"] = "T1"
    if foreign == "exchange":
        other["exchange"] = "kraken_futures"
    elif foreign == "wallet_public_id":
        other["wallet_public_id"] = "01975a8b-3c7d-7000-8001-" + fixtures.WALLET[-12:]
    else:
        other["client_order_id"] = "other"
    coord._unbooked_fills[shard_key] = [mine, other]
    coord.trade_service.apply_venue_event(
        {**event, "id": coord.trade_service.next_synthetic_event_id(shard_key)}
    )
    await coord._sync_fill_to_trade_service(publication, live, event, 0.0)
    assert coord._unbooked_fills.get(shard_key, []) == [other]


@pytest.mark.parametrize(("side", "drift"), [("buy", 5e-10), ("sell", 0.25), ("sell", 0.0)])
async def test_live_fill_requires_exact_starting_quantity(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, side: str, drift: float
) -> None:
    """Reject drift even when a spot sale would flatten both positions.

    Given: a live engine at zero and a shadow inventory with a possible discrepancy.
    When: a spot execution arrives.
    Then: only an aligned position produces a booking and a restartable checkpoint.
    """
    await seed_instrument(alias_repo, BTC, "BTC-USD", None)
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    key = live._shard_key
    await fixtures._record_native_fill(alias_repo, live, 1, {"side": side})
    (event,) = await alias_repo.get_venue_events_after(key, 0)
    monkeypatch.setattr(
        alias_repo, "get_fill_financing", AsyncMock(return_value={event["id"]: "spot"})
    )
    if drift:
        shadow = coord.trade_service._get_or_create_shard(key)
        shadow.position.position_qty = drift
        shadow.position.entry_price = 80.0
        shadow.pool_spot_financing = "spot"
    fill = fixtures.trader_fixtures.fill("E1").model_copy(update={"side": side})
    await coord._handle_execution_fill(fixtures._TOPIC, fill)
    checkpoint = await alias_repo.get_checkpoint(key, datetime.now(UTC))
    booked = await fixtures.trader_fixtures.guard_of(coord).booked_exec_keys(fixtures._KEY)
    assert coord._refuse_failed_recovery_shard(key) is bool(drift)
    if drift:
        assert not booked and checkpoint is None
    else:
        assert booked == {"E1"} and checkpoint is not None
        restored, _ = fixtures._wire_live_handler(monkeypatch, alias_repo)
        restored._restore_trade_service_from_checkpoint(checkpoint, key, [])
        assert await restored._checkpoint_fill_evidence_certain(key, fixtures.WALLET, checkpoint)


@pytest.mark.parametrize("stage", ["dedupe", "witness", "financing"])
async def test_divergence_during_fill_admission(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository, stage: str
) -> None:
    """Hold concurrent fills and sibling strategies without blocking unrelated shards.

    Given: two strategies sharing a live recovery scope.
    When: the scope diverges while the first fill awaits storage.
    Then: neither strategy books a fill and the coordinator can still certify other scopes.
    """
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    await fixtures._record_native_fill(alias_repo, live, 1)
    shard = live._shard_key
    publication = fixtures.trader_fixtures.fill("E1")
    parsed = parse_shard_key(shard)
    assert parsed is not None

    async def diverge(*args: object) -> bool:
        """Simulate another callback failing while admission waits on storage."""
        coord._diverged_live_fill_shards.add(shard)
        coord._failed_recovery_shard_prefixes.add(parsed[:4])
        return False

    method = {
        "dedupe": "_fill_durably_booked",
        "witness": "_find_live_fill_witness",
        "financing": "_resolve_spot_fill_financing",
    }[stage]
    monkeypatch.setattr(coord, method, diverge)
    await coord._handle_execution_fill(fixtures._TOPIC, publication)
    assert live.position_qty == 0.0
    assert not coord._unbooked_fills
    sibling = f"{shard}.second"
    assert coord._fill_scope_diverged(sibling)
    monkeypatch.setattr(live, "_shard_key", sibling)
    await coord._handle_execution_fill(fixtures._TOPIC, publication)
    assert live.position_qty == 0.0
    assert not coord._recovery_certification_failed
    coord._discard_partial_recovery_state()
    assert not coord._fill_scope_diverged(sibling)


async def test_paper_alias_lookup_precedes_engine_mutation(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository
) -> None:
    """A failed paper alias lookup must leave both engine and shadow untouched.

    Given: a paper engine with an empty position and no shadow state.
    When: the alias store fails while resolving a published fill.
    Then: both positions remain unchanged.
    """
    coord, engine = fixtures._wire_live_handler(monkeypatch, alias_repo)
    engine.exchange = ExchangeEnum.PAPER
    lookup = AsyncMock(side_effect=OSError("lookup failed"))
    monkeypatch.setattr(coord, "_resolve_live_fill_aliases", lookup)
    with pytest.raises(OSError, match="lookup failed"):
        await coord._process_owned_fill("paper", fixtures.trader_fixtures.fill("E1"), engine)
    lookup.assert_awaited_once()
    assert engine.position_qty == 0.0
    assert not coord.trade_service.known_shard_keys()


async def test_quarantine_preserves_paired_exposure(
    monkeypatch: pytest.MonkeyPatch, alias_repo: SQLAlchemyRepository
) -> None:
    """Expose confirmed paired fills without booking a diverged position.

    Given: a live position whose shadow already contains unrelated inventory.
    When: the first fold fails and a second execution and a terminal arrive.
    Then: both durable event IDs and the terminal reach the paired guard only.
    """
    await seed_instrument(alias_repo, BTC, "BTC-USD", None)
    coord, live = fixtures._wire_live_handler(monkeypatch, alias_repo)
    monkeypatch.setattr(coord, "msg_publisher", AsyncMock())
    key = live._shard_key
    project = AsyncMock()
    terminal = AsyncMock()
    monkeypatch.setattr(coord, "_project_paired_execution_leg_fill", project)
    monkeypatch.setattr(coord, "_project_paired_execution_leg_terminal", terminal)
    shadow = coord.trade_service._get_or_create_shard(key)
    shadow.position.position_qty = 0.25
    shadow.position.entry_price = 80.0
    for sequence in (1, 2):
        await fixtures._record_native_fill(alias_repo, live, sequence)
        fill = fixtures.trader_fixtures.fill(f"E{sequence}").model_copy(
            update={"size": float(sequence), "sequence_id": sequence}
        )
        await coord._handle_execution_fill(fixtures._TOPIC, fill)
    events = await alias_repo.get_venue_events_after(key, 0)
    assert [call.args[1]["id"] for call in project.await_args_list] == [e["id"] for e in events]
    assert project.await_count == 2
    await coord._handle_execution_fill(fixtures._TOPIC, fixtures.trader_fixtures.fill("unknown"))
    for status in ("partial", "filled"):
        status_only = fixtures.trader_fixtures.fill(None, status).model_copy(
            update={"last_size": 0.0}
        )
        await coord._handle_execution_fill(fixtures._TOPIC, status_only)
    terminal.assert_awaited_once_with(
        PairedLegOrderScope("cid-1", status_only.wallet_public_id, "kraken", "live", "BTC-USD"),
        "filled",
        None,
    )
    await coord._project_held_fill(status_only, coord._live_fill_event(status_only, live))
    assert project.await_count == 2
    assert live.position_qty == 1.0
    assert not coord._unbooked_fills
    assert await alias_repo.get_checkpoint(key, datetime.now(UTC)) is None
