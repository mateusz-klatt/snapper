"""Tests for authoritative paper/live tick-feed routing and execution-plan guards."""

from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from typing import cast
from unittest.mock import AsyncMock
from unittest.mock import MagicMock
from unittest.mock import patch
from uuid import uuid7

import pytest
from pydantic import ValidationError
from sqlalchemy import select

from snapper.application.plans.bracket import BracketEvaluator
from snapper.application.plans.manual_once import ManualOnceEvaluator
from snapper.application.plans.routing import VALID_LIVE_TICK_EXCHANGES
from snapper.application.plans.routing import PlanRouteRefusal
from snapper.application.plans.routing import PlanTickRouteQuery
from snapper.application.plans.routing import ResolvedPlanTickRoute
from snapper.application.plans.routing import is_tick_routed_plan_type
from snapper.application.plans.routing import live_tick_route_key
from snapper.application.plans.routing import resolve_plan_tick_route
from snapper.application.plans.routing import validate_plan_live_product
from snapper.application.plans.routing import validate_plan_mode_venue
from snapper.application.plans.service import PlanExecutorService
from snapper.application.plans.trailing_stop import TrailingStopEvaluator
from snapper.core.types import ExecutionPlanStatusEnum
from snapper.core.types import MarketDataExchange
from snapper.core.types import TradeCommandStatusEnum
from snapper.data.models import Instrument
from snapper.data.models import InstrumentOrderCapability
from snapper.data.models import Symbol
from snapper.data.models import TradeCommand
from snapper.data.repository import Repository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import where_active
from snapper.data.repository_types import ExecutionPlanInsertRow
from snapper.data.repository_types import ExecutionPlanRow
from snapper.data.repository_types import TradeCommandInsertRow
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber
from snapper.messaging.schemas.data import TickData
from tests.helpers.live_admission import admitting_caps_enforcer


def _now() -> datetime:
    """Return current timezone-aware UTC timestamp."""
    return datetime.now(UTC)


@pytest.fixture
async def routing_repo(tmp_path: Path) -> AsyncIterator[SQLAlchemyRepository]:
    """Provide an isolated SQLite repository for routing and recovery tests."""
    repo = SQLAlchemyRepository(f"sqlite+aiosqlite:///{tmp_path / 'routing.db'}")
    await repo.create_all()
    try:
        yield repo
    finally:
        await repo.engine.dispose()


@dataclass(frozen=True)
class PaperInstrumentSpec:
    """Fixture specification for seeding a paper instrument and its optional source twin."""

    native_symbol: str = "BTC-USD"
    source_exchange: str | None = "kraken"
    create_source_twin: bool = True
    symbol_id: str | None = None
    as_of: datetime | None = None
    known_to: datetime | None = None


@dataclass(frozen=True)
class PlanSeedSpec:
    """Fixture specification for persisting one test execution plan row."""

    instrument_public_id: str
    exchange: str
    mode: str
    plan_type: str = "trailing_stop"
    side: str = "buy"
    params: dict[str, Any] | None = None
    status: str = "armed"


async def _seed_symbol_and_instruments(
    repo: SQLAlchemyRepository,
    spec: PaperInstrumentSpec | None = None,
) -> dict[str, str]:
    """Seed active Symbol (or reuse existing), optional source twin, paper Instrument, and caps.

    Args:
        repo: Target SQLite repository.
        spec: Instrument seeding options.

    Returns:
        Dictionary containing ``symbol_id``, ``paper_inst_id``, and optional ``source_inst_id``.
    """
    cfg = spec or PaperInstrumentSpec()
    ts = cfg.as_of or (_now() - timedelta(minutes=5))
    symbol_id = cfg.symbol_id or str(uuid7())
    paper_inst_id = str(uuid7())
    source_inst_id = str(uuid7())
    stamp: dict[str, Any] = {
        "timestamp": ts,
        "session_id": f"seed-{uuid7().hex[:8]}",
        "sequence_id": 1,
    }
    base, _, quote = cfg.native_symbol.partition("-")
    rows: list[Any] = []
    if cfg.symbol_id is None:
        rows.append(
            Symbol(
                public_id=symbol_id,
                native_symbol=cfg.native_symbol,
                base=base,
                quote=quote or "USD",
                asset_type="crypto",
                created_at=ts,
                **stamp,
            )
        )
    rows.extend(
        [
            Instrument(
                public_id=paper_inst_id,
                symbol_public_id=symbol_id,
                exchange="paper",
                source_exchange=cfg.source_exchange,
                known_to=cfg.known_to,
                **stamp,
            ),
            InstrumentOrderCapability(
                instrument_public_id=paper_inst_id,
                exchange="paper",
                supported_order_types=["market", "limit"],
                supports_post_only=False,
                supports_reduce_only=True,
                supports_amend_in_place=False,
                supports_native_stop_loss=False,
                supports_native_take_profit=False,
                supports_trailing_stop_client_side=False,
                supports_market_making=False,
                supports_short_selling=True,
                supports_leverage=True,
                max_leverage_long=5.0,
                max_leverage_short=5.0,
                top_of_book_quality="realtime",
                **stamp,
            ),
        ]
    )
    if cfg.create_source_twin and cfg.source_exchange is not None:
        rows.append(
            Instrument(
                public_id=source_inst_id,
                symbol_public_id=symbol_id,
                exchange=cfg.source_exchange,
                source_exchange=None,
                **stamp,
            )
        )
    async with repo.session() as session:
        session.add_all(rows)
        await session.commit()
    result = {"symbol_id": symbol_id, "paper_inst_id": paper_inst_id}
    if cfg.create_source_twin and cfg.source_exchange is not None:
        result["source_inst_id"] = source_inst_id
    return result


async def _seed_live_instrument(
    repo: SQLAlchemyRepository,
    *,
    native_symbol: str,
    exchange: str,
    as_of: datetime | None = None,
) -> str:
    """Seed one active Symbol + live Instrument + reduce-only capability row.

    Args:
        repo: Target SQLite repository.
        native_symbol: Canonical native symbol spelling.
        exchange: Live venue identifier.
        as_of: Optional version timestamp.

    Returns:
        The seeded instrument public id.
    """
    ts = as_of or (_now() - timedelta(minutes=5))
    symbol_id = str(uuid7())
    inst_id = str(uuid7())
    stamp: dict[str, Any] = {
        "timestamp": ts,
        "session_id": f"seed-live-{uuid7().hex[:8]}",
        "sequence_id": 1,
    }
    base, _, quote = native_symbol.partition("-")
    async with repo.session() as session:
        session.add_all(
            [
                Symbol(
                    public_id=symbol_id,
                    native_symbol=native_symbol,
                    base=base,
                    quote=quote or "USD",
                    asset_type="crypto",
                    created_at=ts,
                    **stamp,
                ),
                Instrument(
                    public_id=inst_id,
                    symbol_public_id=symbol_id,
                    exchange=exchange,
                    source_exchange=None,
                    **stamp,
                ),
                InstrumentOrderCapability(
                    instrument_public_id=inst_id,
                    exchange=exchange,
                    supported_order_types=["market", "limit"],
                    supports_post_only=False,
                    supports_reduce_only=True,
                    supports_amend_in_place=False,
                    supports_native_stop_loss=False,
                    supports_native_take_profit=False,
                    supports_trailing_stop_client_side=False,
                    supports_market_making=False,
                    supports_short_selling=True,
                    supports_leverage=True,
                    max_leverage_long=5.0,
                    max_leverage_short=5.0,
                    top_of_book_quality="realtime",
                    **stamp,
                ),
            ]
        )
        await session.commit()
    return inst_id


async def _insert_plan(
    repo: SQLAlchemyRepository,
    spec: PlanSeedSpec,
) -> ExecutionPlanRow:
    """Insert an execution plan row into SQLite and reload it.

    Args:
        repo: Target SQLite repository.
        spec: Plan row specification.

    Returns:
        The persisted :class:`ExecutionPlanRow`.
    """
    now = _now()
    default_params: dict[str, Any] = {
        "native_instrument": "BTC-USD",
        "trailing_pct": 5.0,
        "min_lock_pct": 0.0,
        "entry_price": 100.0,
    }
    row: ExecutionPlanInsertRow = {
        "plan_type": spec.plan_type,
        "created_by_user_id": "test-user",
        "created_via": "api",
        "instrument_public_id": spec.instrument_public_id,
        "exchange": spec.exchange,
        "mode": spec.mode,
        "shard_key": f"{spec.exchange}.BTC-USD.{spec.mode}",
        "wallet_public_id": f"wallet-{uuid7().hex[:8]}",
        "total_quantity": 1.0,
        "side": spec.side,
        "params": spec.params if spec.params is not None else default_params,
        "status": spec.status,
        "created_at": now,
        "idempotency_key": f"idem-{uuid7().hex}",
        "session_id": f"sess-{uuid7().hex[:8]}",
        "sequence_id": 1,
        "timestamp": now,
    }
    _plan_id, public_id = await repo.insert_execution_plan(row)
    loaded = await repo.get_execution_plan(public_id, as_of=None)
    assert loaded is not None
    return loaded


def _make_service(repo: SQLAlchemyRepository) -> PlanExecutorService:
    """Construct a PlanExecutorService bound to an isolated SQLite repository."""
    with (
        patch("snapper.application.plans.service.get_repository", return_value=repo),
        patch("snapper.application.plans.service.get_settings", return_value=MagicMock()),
    ):
        return PlanExecutorService(caps_enforcer=admitting_caps_enforcer())


def _make_tick(
    *,
    exchange: MarketDataExchange,
    instrument: str,
    last: float,
) -> TickData:
    """Construct a valid live market-data TickData frame."""
    return TickData(
        public_id=str(uuid7()),
        timestamp=_now(),
        session_id="tick-sess",
        sequence_id=1,
        instrument=instrument,
        exchange=exchange,
        volume=1.0,
        bid=last,
        ask=last,
        last=last,
    )


async def _trade_commands_for_plan(
    repo: SQLAlchemyRepository, plan_public_id: str
) -> list[TradeCommand]:
    """Query all active TradeCommand rows linked to one plan."""
    async with repo.session() as session:
        result = await session.execute(
            select(TradeCommand).where(
                TradeCommand.correlation_id == plan_public_id,
                *where_active(TradeCommand, _now()),
            )
        )
        return list(result.scalars().all())


class TestRoutingPrimitives:
    """Unit tests for mode/venue, live-product, and schema invariants."""

    def test_paper_tick_data_fails_schema_validation(self) -> None:
        """Paper is excluded from MarketDataExchange and rejected by TickData.

        Given: a TickData payload whose exchange is ``"paper"``,
        When: Pydantic validates the tick frame,
        Then: ValidationError is raised because paper never emits market ticks.
        """
        with pytest.raises(ValidationError):
            TickData.model_validate(
                {
                    "public_id": str(uuid7()),
                    "timestamp": _now().isoformat(),
                    "session_id": "s1",
                    "sequence_id": 1,
                    "instrument": "BTC-USD",
                    "exchange": "paper",
                    "volume": 0.0,
                    "bid": 100.0,
                    "ask": 100.0,
                    "last": 100.0,
                }
            )

    def test_tick_routed_plan_type_classification(self) -> None:
        """Only trailing_stop and bracket are classified as tick-routed plans.

        Given: trailing_stop, bracket, and manual_once plan types,
        When: is_tick_routed_plan_type inspects each,
        Then: only trailing_stop and bracket return True.
        """
        assert is_tick_routed_plan_type("trailing_stop") is True
        assert is_tick_routed_plan_type("bracket") is True
        assert is_tick_routed_plan_type("manual_once") is False

    def test_validate_plan_mode_venue_enforces_symmetry(self) -> None:
        """Mode and exchange must agree before arming any plan.

        Given: consistent and inconsistent ``(mode, exchange)`` pairs,
        When: validate_plan_mode_venue checks each pair,
        Then: paper+paper and live+kraken pass; mismatched or unknown modes refuse.
        """
        assert validate_plan_mode_venue("paper", "paper") is None
        assert validate_plan_mode_venue("live", "kraken") is None

        paper_on_futures = validate_plan_mode_venue("paper", "kraken_futures")
        assert paper_on_futures is not None
        assert paper_on_futures.error_code == "inconsistent_mode_venue"
        assert "inconsistent_mode_venue:" in paper_on_futures.format_error()
        assert paper_on_futures.to_http_detail()["exchange"] == "kraken_futures"

        live_on_paper = validate_plan_mode_venue("live", "paper")
        assert live_on_paper is not None
        assert live_on_paper.error_code == "inconsistent_mode_venue"

        unknown_mode = validate_plan_mode_venue("shadow", "kraken")
        assert unknown_mode is not None
        assert unknown_mode.error_code == "inconsistent_mode_venue"

    def test_validate_plan_live_product_guards_live_only(self) -> None:
        """Live execution product guard refuses disabled venues/assets and skips paper.

        Given: paper mode, live Kraken spot currency, live kraken_futures, and
            live Kraken tokenized asset inputs,
        When: validate_plan_live_product evaluates each,
        Then: paper and Kraken spot currency pass while futures and tokenized assets refuse.
        """
        assert validate_plan_live_product("paper", "kraken_futures", "BTC-USD-PERP") is None
        with patch(
            "snapper.application.trade.execution_products.native_to_kraken_asset_class",
            return_value="currency",
        ):
            assert validate_plan_live_product("live", "kraken", "BTC-USD") is None

        futures_refusal = validate_plan_live_product("live", "kraken_futures", "BTC-USD-PERP")
        assert futures_refusal is not None
        assert futures_refusal.error_code == "derivative_accounting_unavailable"

        with patch(
            "snapper.application.trade.execution_products.native_to_kraken_asset_class",
            return_value="tokenized_asset",
        ):
            token_refusal = validate_plan_live_product("live", "kraken", "AAPLX-USD")
        assert token_refusal is not None
        assert token_refusal.error_code == "tokenized_unit_accounting_unavailable"

    async def test_repository_base_get_instrument_tick_route_defaults_none(self) -> None:
        """Repository base default returns None when unimplemented.

        Given: the base Repository coroutine method invoked directly,
        When: get_instrument_tick_route is awaited,
        Then: it returns None safely.
        """
        result = await Repository.get_instrument_tick_route(
            cast(Repository, object()),
            "inst-1",
            as_of=_now(),
        )
        assert result is None


class TestRepositoryAndRouteResolution:
    """SQLite-backed tests for temporal get_instrument_tick_route and resolve_plan_tick_route."""

    async def test_resolves_paper_route_and_honors_temporal_as_of(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Paper instrument binds to its active source twin only while active at as_of.

        Given: a paper BTC-USD instrument backed by kraken valid during [t1, t2),
        When: resolve_plan_tick_route queries at t1+1s vs t2+1s (after closure),
        Then: t1+1s resolves route_key ``kraken:BTC-USD`` and t2+1s refuses.
        """
        t1 = _now() - timedelta(minutes=10)
        t2 = _now() - timedelta(minutes=5)
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="BTC-USD",
                source_exchange="kraken",
                as_of=t1,
                known_to=t2,
            ),
        )
        active = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=t1 + timedelta(seconds=1),
                native_instrument="BTC-USD",
                params_source_exchange="kraken",
            ),
        )
        assert isinstance(active, ResolvedPlanTickRoute)
        assert active.tick_exchange == "kraken"
        assert active.native_instrument == "BTC-USD"
        assert active.route_key == "kraken:BTC-USD"
        assert active.execution_exchange == "paper"
        assert active.mode == "paper"
        assert active.source_exchange == "kraken"

        expired = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=t2 + timedelta(seconds=1),
            ),
        )
        assert isinstance(expired, PlanRouteRefusal)
        assert expired.error_code == "instrument_route_unavailable"

    async def test_refuses_all_unsafe_paper_and_live_route_conditions(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Every missing, mismatched, or disabled routing precondition returns a refusal.

        Given: instruments covering missing source_exchange, missing source twin,
            source_exchange mismatch, exchange mismatch, symbol mismatch, unsupported
            feed exchange, disabled live futures, and valid live spot,
        When: resolve_plan_tick_route evaluates each query,
        Then: each refusal reports the exact structured error_code and valid live spot passes.
        """
        now = _now()
        no_source = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="ETH-USD",
                source_exchange=None,
                create_source_twin=False,
            ),
        )
        refusal_no_source = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=no_source["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=now,
            ),
        )
        assert isinstance(refusal_no_source, PlanRouteRefusal)
        assert refusal_no_source.error_code == "paper_source_feed_unavailable"

        no_twin = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="SOL-USD",
                source_exchange="kraken",
                create_source_twin=False,
            ),
        )
        refusal_no_twin = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=no_twin["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=now,
            ),
        )
        assert isinstance(refusal_no_twin, PlanRouteRefusal)
        assert refusal_no_twin.error_code == "paper_source_instrument_unavailable"

        valid_paper = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="ADA-USD",
                source_exchange="kraken",
                create_source_twin=True,
            ),
        )
        refusal_params_src = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=valid_paper["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=now,
                params_source_exchange="walutomat",
            ),
        )
        assert isinstance(refusal_params_src, PlanRouteRefusal)
        assert refusal_params_src.error_code == "paper_source_exchange_mismatch"

        refusal_symbol = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=valid_paper["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=now,
                native_instrument="WRONG-USD",
            ),
        )
        assert isinstance(refusal_symbol, PlanRouteRefusal)
        assert refusal_symbol.error_code == "instrument_symbol_mismatch"

        refusal_exchange = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=valid_paper["paper_inst_id"],
                exchange="kraken",
                mode="live",
                as_of=now,
            ),
        )
        assert isinstance(refusal_exchange, PlanRouteRefusal)
        assert refusal_exchange.error_code == "instrument_exchange_mismatch"

        refusal_mode = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=valid_paper["paper_inst_id"],
                exchange="kraken_futures",
                mode="paper",
                as_of=now,
            ),
        )
        assert isinstance(refusal_mode, PlanRouteRefusal)
        assert refusal_mode.error_code == "inconsistent_mode_venue"

        unsupported_inst = await _seed_live_instrument(
            routing_repo, native_symbol="FOO-USD", exchange="unsupported_venue"
        )
        refusal_feed = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=unsupported_inst,
                exchange="unsupported_venue",
                mode="live",
                as_of=now,
            ),
        )
        assert isinstance(refusal_feed, PlanRouteRefusal)
        assert refusal_feed.error_code == "tick_feed_exchange_unsupported"

        futures_inst = await _seed_live_instrument(
            routing_repo, native_symbol="BTC-USD-PERP", exchange="kraken_futures"
        )
        refusal_futures = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=futures_inst,
                exchange="kraken_futures",
                mode="live",
                as_of=now,
            ),
        )
        assert isinstance(refusal_futures, PlanRouteRefusal)
        assert refusal_futures.error_code == "derivative_accounting_unavailable"

        live_spot_inst = await _seed_live_instrument(
            routing_repo, native_symbol="BTC-USD", exchange="kraken"
        )
        with patch(
            "snapper.application.trade.execution_products.native_to_kraken_asset_class",
            return_value="currency",
        ):
            live_route = await resolve_plan_tick_route(
                routing_repo,
                PlanTickRouteQuery(
                    instrument_public_id=live_spot_inst,
                    exchange="kraken",
                    mode="live",
                    as_of=now,
                ),
            )
        assert isinstance(live_route, ResolvedPlanTickRoute)
        assert live_route.route_key == "kraken:BTC-USD"
        assert live_route.source_exchange is None


class TestPlanExecutorPaperRouting:
    """Service-level tests for registration, recovery, tick isolation, drift, and failure states."""

    async def test_paper_trailing_stop_ignores_wrong_venue_and_emits_one_paper_child(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Only authoritative source ticks advance and fire a paper trailing stop.

        Given: a paper BTC-USD trailing stop bound to source_exchange=kraken,
        When: _recover_plans registers it, wrong-venue BTC-USD ticks arrive on
            walutomat and kraken_futures, then kraken ticks 100 -> 120 -> 113 arrive,
        Then: wrong-venue ticks leave peak/stop untouched; kraken ticks advance
            peak to 120, stop to 114, and emit exactly one reduce-only paper SELL.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                params={
                    "native_instrument": "BTC-USD",
                    "source_exchange": "kraken",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )
        service = _make_service(routing_repo)
        await service._recover_plans()

        pid = plan["public_id"]
        assert pid in service.plans
        assert "kraken:BTC-USD" in service._runtime_symbol_index
        assert "paper:BTC-USD" not in service._runtime_symbol_index

        for wrong_venue in ("walutomat", "kraken_futures"):
            await service._handle_tick(
                f"market.{wrong_venue}.BTC-USD.ticks",
                _make_tick(exchange=wrong_venue, instrument="BTC-USD", last=200.0),
            )
            await service._handle_tick(
                f"market.{wrong_venue}.BTC-USD.ticks",
                _make_tick(exchange=wrong_venue, instrument="BTC-USD", last=50.0),
            )
        state_after_wrong = service.evaluators[pid].build_checkpoint_state(service.plans[pid])
        assert state_after_wrong["peak_price"] == 0.0
        assert await _trade_commands_for_plan(routing_repo, pid) == []

        for price in (100.0, 120.0, 113.0):
            await service._handle_tick(
                "market.kraken.BTC-USD.ticks",
                _make_tick(exchange="kraken", instrument="BTC-USD", last=price),
            )
        commands = await _trade_commands_for_plan(routing_repo, pid)
        assert len(commands) == 1
        assert commands[0].exchange == "paper"
        assert commands[0].mode == "paper"
        assert commands[0].side == "sell"
        assert commands[0].reduce_only is True

    async def test_same_symbol_different_sources_and_clean_unregistration(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Paper and live plans sharing one symbol on different venues stay isolated.

        Given: one BTC-USD symbol backing both a paper instrument sourced from kraken
            and a live instrument on walutomat,
        When: both plans recover, a kraken breach tick arrives, and unregister runs
            on the walutomat plan,
        Then: only the kraken-sourced paper plan fires a paper command, and unregister
            cleanly removes only the walutomat bucket while preserving kraken:BTC-USD.
        """
        kraken_seed = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        walutomat_inst_id = str(uuid7())
        ts = _now() - timedelta(minutes=5)
        async with routing_repo.session() as session:
            session.add_all(
                [
                    Instrument(
                        public_id=walutomat_inst_id,
                        symbol_public_id=kraken_seed["symbol_id"],
                        exchange="walutomat",
                        source_exchange=None,
                        timestamp=ts,
                        session_id="wal-seed",
                        sequence_id=1,
                    ),
                    InstrumentOrderCapability(
                        instrument_public_id=walutomat_inst_id,
                        exchange="walutomat",
                        supported_order_types=["market", "limit"],
                        supports_post_only=False,
                        supports_reduce_only=True,
                        supports_amend_in_place=False,
                        supports_native_stop_loss=False,
                        supports_native_take_profit=False,
                        supports_trailing_stop_client_side=False,
                        supports_market_making=False,
                        supports_short_selling=True,
                        supports_leverage=True,
                        max_leverage_long=5.0,
                        max_leverage_short=5.0,
                        top_of_book_quality="realtime",
                        timestamp=ts,
                        session_id="wal-seed",
                        sequence_id=1,
                    ),
                ]
            )
            await session.commit()
        kraken_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=kraken_seed["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                params={"native_instrument": "BTC-USD", "sl_price": 95.0},
            ),
        )
        walutomat_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=walutomat_inst_id,
                exchange="walutomat",
                mode="live",
                plan_type="bracket",
                params={"native_instrument": "BTC-USD", "sl_price": 95.0},
            ),
        )
        service = _make_service(routing_repo)
        await service._recover_plans()
        assert service._runtime_symbol_index["kraken:BTC-USD"] == {kraken_plan["public_id"]}
        assert service._runtime_symbol_index["walutomat:BTC-USD"] == {walutomat_plan["public_id"]}

        await service._handle_tick(
            "market.kraken.BTC-USD.ticks",
            _make_tick(exchange="kraken", instrument="BTC-USD", last=90.0),
        )
        kraken_cmds = await _trade_commands_for_plan(routing_repo, kraken_plan["public_id"])
        assert len(kraken_cmds) == 1
        assert kraken_cmds[0].exchange == "paper"
        assert kraken_cmds[0].mode == "paper"
        assert await _trade_commands_for_plan(routing_repo, walutomat_plan["public_id"]) == []

        service._unregister_plan(walutomat_plan["public_id"])
        assert "walutomat:BTC-USD" not in service._runtime_symbol_index
        assert walutomat_plan["public_id"] not in service._registered_symbol_keys
        assert walutomat_plan["public_id"] not in service._registered_route_bindings
        assert kraken_plan["public_id"] in service._runtime_symbol_index["kraken:BTC-USD"]

    async def test_recover_fails_missing_source_inconsistent_mode_and_disabled_live_product(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Recovery fails plans explicitly whenever a safe route or live product is absent.

        Given: three persisted armed trailing-stop plans:
            1) paper instrument with source_exchange=None,
            2) inconsistent kraken_futures + mode=paper,
            3) disabled live product kraken_futures + mode=live,
        When: _recover_plans runs,
        Then: all three transition to status=failed with visible last_error,
            record plan_route_failed decisions, emit zero commands, and stay unregistered.
        """
        no_source = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="ETH-USD",
                source_exchange=None,
                create_source_twin=False,
            ),
        )
        futures_inst = await _seed_live_instrument(
            routing_repo, native_symbol="BTC-USD-PERP", exchange="kraken_futures"
        )
        missing_source_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=no_source["paper_inst_id"],
                exchange="paper",
                mode="paper",
                params={
                    "native_instrument": "ETH-USD",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )
        mismatched_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=futures_inst,
                exchange="kraken_futures",
                mode="paper",
                params={
                    "native_instrument": "BTC-USD-PERP",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )
        disabled_live_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=futures_inst,
                exchange="kraken_futures",
                mode="live",
                params={
                    "native_instrument": "BTC-USD-PERP",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )

        service = _make_service(routing_repo)
        await service._recover_plans()

        assert service.plans == {}
        assert service._runtime_symbol_index == {}
        expected_codes = {
            missing_source_plan["public_id"]: "paper_source_feed_unavailable",
            mismatched_plan["public_id"]: "inconsistent_mode_venue",
            disabled_live_plan["public_id"]: "derivative_accounting_unavailable",
        }
        for pid, code in expected_codes.items():
            reloaded = await routing_repo.get_execution_plan(pid, as_of=_now())
            assert reloaded is not None
            assert reloaded["status"] == ExecutionPlanStatusEnum.FAILED
            assert reloaded["last_error"] is not None
            assert code in reloaded["last_error"]
            assert await _trade_commands_for_plan(routing_repo, pid) == []
            decisions = await routing_repo.list_execution_plan_decisions(
                plan_public_id=pid, as_of=_now(), limit=10
            )
            assert any(d["decision_type"] == "plan_route_failed" for d in decisions)

    async def test_dispatch_fails_when_source_revoked_or_drifted_after_registration(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Fire-time dispatch re-verifies route validity and detects source drift.

        Given: two registered paper plans bound to kraken:BTC-USD where one loses its
            source instrument before breach and the other's source_exchange changes to
            walutomat before breach,
        When: kraken breach ticks arrive,
        Then: both plans fail explicitly with zero child commands emitted.
        """
        seed_revoked = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        seed_drifted = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="ETH-USD", source_exchange="kraken"),
        )
        revoked_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seed_revoked["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                params={"native_instrument": "BTC-USD", "sl_price": 95.0},
            ),
        )
        drifted_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seed_drifted["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                params={"native_instrument": "ETH-USD", "sl_price": 95.0},
            ),
        )
        service = _make_service(routing_repo)
        await service._recover_plans()

        cutoff = _now()
        async with routing_repo.session() as session:
            revoked_src = (
                await session.execute(
                    select(Instrument).where(Instrument.public_id == seed_revoked["source_inst_id"])
                )
            ).scalar_one()
            revoked_src.known_to = cutoff - timedelta(seconds=1)

            drifted_paper = (
                await session.execute(
                    select(Instrument).where(Instrument.public_id == seed_drifted["paper_inst_id"])
                )
            ).scalar_one()
            drifted_paper.source_exchange = "walutomat"
            session.add(
                Instrument(
                    public_id=str(uuid7()),
                    symbol_public_id=seed_drifted["symbol_id"],
                    exchange="walutomat",
                    source_exchange=None,
                    timestamp=cutoff - timedelta(seconds=1),
                    session_id="drift-seed",
                    sequence_id=2,
                )
            )
            await session.commit()

        await service._handle_tick(
            "market.kraken.BTC-USD.ticks",
            _make_tick(exchange="kraken", instrument="BTC-USD", last=90.0),
        )
        await service._handle_tick(
            "market.kraken.ETH-USD.ticks",
            _make_tick(exchange="kraken", instrument="ETH-USD", last=90.0),
        )
        for pid, expected_code in (
            (revoked_plan["public_id"], "paper_source_instrument_unavailable"),
            (drifted_plan["public_id"], "plan_route_drifted"),
        ):
            reloaded = await routing_repo.get_execution_plan(pid, as_of=_now())
            assert reloaded is not None
            assert reloaded["status"] == ExecutionPlanStatusEnum.FAILED
            assert reloaded["last_error"] is not None
            assert expected_code in reloaded["last_error"]
            assert await _trade_commands_for_plan(routing_repo, pid) == []

    async def test_retry_fired_protection_aborts_on_invalid_route(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Protective halt retry also re-checks route safety before re-emitting.

        Given: an active paper plan whose source twin has expired and a retry source,
        When: _retry_fired_protection executes,
        Then: it fails the plan explicitly without emitting a replacement command.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="BTC-USD",
                source_exchange="kraken",
                create_source_twin=False,
            ),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                status="active",
                params={
                    "native_instrument": "BTC-USD",
                    "child_client_order_ids": ["cid-1"],
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )
        service = _make_service(routing_repo)
        fake_route = ResolvedPlanTickRoute(
            tick_exchange="kraken",
            native_instrument="BTC-USD",
            route_key="kraken:BTC-USD",
            execution_exchange="paper",
            mode="paper",
            source_exchange="kraken",
        )
        service._register_plan(plan, TrailingStopEvaluator(), tick_route=fake_route)
        with patch(
            "snapper.application.plans.service.load_protective_retry_source",
            AsyncMock(return_value={"public_id": "prev-cmd"}),
        ):
            await service._retry_fired_protection(plan["public_id"], _now())

        reloaded = await routing_repo.get_execution_plan(plan["public_id"], as_of=_now())
        assert reloaded is not None
        assert reloaded["status"] == ExecutionPlanStatusEnum.FAILED
        assert plan["public_id"] not in service.plans

    async def test_register_plan_direct_guards_and_reregistration(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Direct _register_plan enforces mode/venue, paper route requirement, and key swaps.

        Given: invalid mode/venue, paper tick plan without tick_route, mismatched
            tick_route target, and valid re-registration under a different route key,
        When: _register_plan is called directly,
        Then: invalid inputs raise ValueError and re-registration prunes the stale bucket.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        service = _make_service(routing_repo)

        bad_mode = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="kraken_futures",
                mode="paper",
            ),
        )
        with pytest.raises(ValueError, match="inconsistent_mode_venue"):
            service._register_plan(bad_mode, TrailingStopEvaluator())

        paper_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
            ),
        )
        with pytest.raises(ValueError, match="paper_source_feed_unavailable"):
            service._register_plan(paper_plan, TrailingStopEvaluator())

        wrong_route = ResolvedPlanTickRoute(
            tick_exchange="kraken",
            native_instrument="BTC-USD",
            route_key="kraken:BTC-USD",
            execution_exchange="kraken",
            mode="live",
            source_exchange=None,
        )
        with pytest.raises(ValueError, match="inconsistent_mode_venue"):
            service._register_plan(paper_plan, TrailingStopEvaluator(), tick_route=wrong_route)

        route_a = ResolvedPlanTickRoute(
            tick_exchange="kraken",
            native_instrument="BTC-USD",
            route_key="kraken:BTC-USD",
            execution_exchange="paper",
            mode="paper",
            source_exchange="kraken",
        )
        route_b = ResolvedPlanTickRoute(
            tick_exchange="walutomat",
            native_instrument="BTC-USD",
            route_key="walutomat:BTC-USD",
            execution_exchange="paper",
            mode="paper",
            source_exchange="walutomat",
        )
        service._register_plan(paper_plan, TrailingStopEvaluator(), tick_route=route_a)
        assert "kraken:BTC-USD" in service._runtime_symbol_index
        service._register_plan(paper_plan, TrailingStopEvaluator(), tick_route=route_b)
        assert "kraken:BTC-USD" not in service._runtime_symbol_index
        assert paper_plan["public_id"] in service._runtime_symbol_index["walutomat:BTC-USD"]

        manual_paper = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="manual_once",
                params={"native_instrument": "BTC-USD", "order_type": "market"},
            ),
        )
        assert await service.register_plan_verified(manual_paper, ManualOnceEvaluator()) is True
        assert manual_paper["public_id"] in service.plans
        assert manual_paper["public_id"] not in service._registered_symbol_keys

    async def test_fail_unroutable_plan_swallows_persistence_error(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """A repository write error during failure persistence does not crash recovery.

        Given: a service whose repository raises on update_execution_plan_status,
        When: _fail_unroutable_plan runs,
        Then: the plan is unregistered from memory and no exception escapes.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
            ),
        )
        service = _make_service(routing_repo)
        service.repository = AsyncMock()
        service.repository.update_execution_plan_status = AsyncMock(
            side_effect=RuntimeError("db write failed")
        )
        refusal = PlanRouteRefusal(
            error_code="paper_source_feed_unavailable",
            message="missing source",
            details={},
        )
        await service._fail_unroutable_plan(plan, refusal, trigger="recovery")
        assert plan["public_id"] not in service.plans

    async def test_resolve_rejects_polygon_and_validates_live_tick_frames(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Live tick routing rejects polygon and live_tick_route_key enforces topic and origin.

        Given: paper and live instruments targeting polygon, plus live, replay, polygon,
            and mismatched-topic TickData frames,
        When: resolve_plan_tick_route and live_tick_route_key evaluate them,
        Then: polygon is rejected on both paper and live routes, replay/mismatched frames
            return None, and only authoritative live tick frames resolve to a route key.
        """
        paper_poly = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="AAPL", source_exchange="polygon"),
        )
        paper_refusal = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=paper_poly["paper_inst_id"],
                exchange="paper",
                mode="paper",
                as_of=_now(),
                native_instrument="AAPL",
            ),
        )
        assert isinstance(paper_refusal, PlanRouteRefusal)
        assert paper_refusal.error_code == "paper_source_feed_unavailable"

        live_poly_id = await _seed_live_instrument(
            routing_repo, native_symbol="MSFT", exchange="polygon"
        )
        live_refusal = await resolve_plan_tick_route(
            routing_repo,
            PlanTickRouteQuery(
                instrument_public_id=live_poly_id,
                exchange="polygon",
                mode="live",
                as_of=_now(),
                native_instrument="MSFT",
            ),
        )
        assert isinstance(live_refusal, PlanRouteRefusal)
        assert live_refusal.error_code == "tick_feed_exchange_unsupported"

        bound = ResolvedPlanTickRoute(
            tick_exchange="kraken",
            native_instrument="BTC-USD",
            route_key="kraken:BTC-USD",
            execution_exchange="paper",
            mode="paper",
            source_exchange="kraken",
        )
        assert bound.expected_tick_topic == "market.kraken.BTC-USD.ticks"

        live_tick = _make_tick(exchange="kraken", instrument="BTC-USD", last=100.0)
        assert live_tick_route_key("market.kraken.BTC-USD.ticks", live_tick) == "kraken:BTC-USD"
        assert live_tick_route_key("market.paper.kraken.BTC-USD.ticks", live_tick) is None
        assert live_tick_route_key("market.kraken.ETH-USD.ticks", live_tick) is None
        assert live_tick_route_key("market.kraken.BTC-USD.candles.1m", live_tick) is None

        replay_tick = live_tick.model_copy(update={"origin": "replay"})
        assert live_tick_route_key("market.paper.kraken.BTC-USD.ticks", replay_tick) is None
        assert live_tick_route_key("market.kraken.BTC-USD.ticks", replay_tick) is None

        windowed_tick = live_tick.model_copy(
            update={"replay_window_start": _now() - timedelta(hours=1)}
        )
        assert live_tick_route_key("market.kraken.BTC-USD.ticks", windowed_tick) is None

        polygon_tick = _make_tick(exchange="polygon", instrument="AAPL", last=180.0)
        assert live_tick_route_key("market.polygon.AAPL.ticks", polygon_tick) is None

    async def test_paper_plan_rejects_replay_topic_and_fires_only_on_live_topic(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Paper plans ignore replay frames and trigger only on the bound live tick topic.

        Given: an armed paper trailing stop recovered on authoritative route kraken:BTC-USD,
        When: breaching replay ticks arrive on market.paper.kraken.BTC-USD.ticks (and replay
            origin on the live topic), followed by authoritative live ticks on
            market.kraken.BTC-USD.ticks,
        Then: replay frames do not invoke evaluation, mutate peak/stop state, or emit commands,
            while authoritative live ticks emit exactly one paper close command.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                params={
                    "native_instrument": "BTC-USD",
                    "source_exchange": "kraken",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                },
            ),
        )
        service = _make_service(routing_repo)
        await service._recover_plans()
        assert plan["public_id"] in service.plans

        replay_high = _make_tick(exchange="kraken", instrument="BTC-USD", last=200.0).model_copy(
            update={"origin": "replay"}
        )
        replay_breach = _make_tick(exchange="kraken", instrument="BTC-USD", last=50.0).model_copy(
            update={"origin": "replay"}
        )
        forged_paper_topic = _make_tick(exchange="kraken", instrument="BTC-USD", last=50.0)

        await service._handle_tick("market.paper.kraken.BTC-USD.ticks", replay_high)
        await service._handle_tick("market.paper.kraken.BTC-USD.ticks", replay_breach)
        await service._handle_tick("market.paper.kraken.BTC-USD.ticks", forged_paper_topic)
        await service._handle_tick("market.kraken.BTC-USD.ticks", replay_breach)

        evaluator = service.evaluators[plan["public_id"]]
        assert (
            evaluator.build_checkpoint_state(service.plans[plan["public_id"]])["peak_price"] == 0.0
        )
        assert plan["public_id"] not in service._last_tick_timestamps
        async with routing_repo.session() as session:
            before_cmds = list((await session.execute(select(TradeCommand))).scalars().all())
        assert before_cmds == []

        await service._handle_tick(
            "market.kraken.BTC-USD.ticks",
            _make_tick(exchange="kraken", instrument="BTC-USD", last=120.0),
        )
        await service._handle_tick(
            "market.kraken.BTC-USD.ticks",
            _make_tick(exchange="kraken", instrument="BTC-USD", last=113.0),
        )
        async with routing_repo.session() as session:
            after_cmds = list((await session.execute(select(TradeCommand))).scalars().all())
        assert len(after_cmds) == 1
        assert after_cmds[0].exchange == "paper"
        assert after_cmds[0].mode == "paper"
        assert after_cmds[0].instrument == "BTC-USD"

    async def test_setup_subscriber_uses_live_market_prefixes_only(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Subscriber binds only live market venue prefixes and never market. or market.paper..

        Given: a PlanExecutorService with a real XPUB endpoint configured,
        When: _setup_subscriber runs,
        Then: it subscribes to orders.events. and each live venue prefix in
            VALID_LIVE_TICK_EXCHANGES, excluding market., market.paper., and market.polygon..
        """
        service = _make_service(routing_repo)
        service.settings = MagicMock(zmq_broker_xpub="tcp://127.0.0.1:0")
        subscribed: list[str] = []
        orig_subscribe = ValidatedSubscriber.subscribe

        def _record_subscribe(sub_self: ValidatedSubscriber, topic: str) -> None:
            subscribed.append(topic)
            orig_subscribe(sub_self, topic)

        with patch.object(ValidatedSubscriber, "subscribe", new=_record_subscribe):
            service._setup_subscriber()
        try:
            assert "orders.events." in subscribed
            assert "market." not in subscribed
            assert "market.paper." not in subscribed
            assert "market.polygon." not in subscribed
            for exchange in VALID_LIVE_TICK_EXCHANGES:
                assert f"market.{exchange}." in subscribed
        finally:
            await service.stop()

    async def test_recover_preserves_cancel_requested_paper_bracket_when_source_twin_revoked(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Startup recovery re-emits a stranded cancel even after the paper source twin is revoked.

        Given: a stamped paper bracket in cancel_requested with a durable child create command
            and no cancel command yet (crash between status write and cancel insert), whose
            kraken source twin has been revoked,
        When: PlanExecutorService._recover_plans runs,
        Then: the plan is not failed, stays child-tracked without tick routing, and a cancel
            TradeCommand is inserted for the exact child on exchange='paper', mode='paper'.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="BTC-USD",
                source_exchange="kraken",
                create_source_twin=False,
            ),
        )
        child_cid = f"child-{uuid7().hex[:8]}"
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                status="cancel_requested",
                params={
                    "native_instrument": "BTC-USD",
                    "sl_price": 95.0,
                    "child_client_order_ids": [child_cid],
                },
            ),
        )
        now = _now()
        create_row: TradeCommandInsertRow = {
            "command_type": "create",
            "shard_key": plan["shard_key"],
            "exchange": "paper",
            "instrument": "BTC-USD",
            "mode": "paper",
            "strategy_id": "bracket",
            "client_order_id": child_cid,
            "venue_client_id": child_cid,
            "side": "sell",
            "order_type": "market",
            "quantity": 1.0,
            "price": None,
            "leverage": None,
            "reduce_only": True,
            "status": TradeCommandStatusEnum.DISPATCHED,
            "created_at": now,
            "correlation_id": plan["public_id"],
            "session_id": f"sess-{uuid7().hex[:8]}",
            "sequence_id": 1,
            "timestamp": now,
            "wallet_public_id": plan["wallet_public_id"] or "",
            "operator_public_id": plan["operator_public_id"],
            "user_public_id": None,
            "plan_public_id": plan["public_id"],
            "exchange_order_id": "paper-ord-1",
            "idempotency_key": f"idem-create-{uuid7().hex}",
            "supersedes_command_id": None,
            "source_surface": "strategy",
        }
        await routing_repo.insert_trade_command(create_row)

        service = _make_service(routing_repo)
        await service._recover_plans()

        reloaded = await routing_repo.get_execution_plan(plan["public_id"], as_of=_now())
        assert reloaded is not None
        assert reloaded["status"] == ExecutionPlanStatusEnum.CANCEL_REQUESTED
        assert plan["public_id"] in service.plans
        assert service._client_order_id_index[child_cid] == plan["public_id"]
        assert service._runtime_symbol_index == {}

        pending_cancel = await routing_repo.get_pending_cancel_command_for_client_order_id(
            child_cid, _now()
        )
        assert pending_cancel is not None
        assert pending_cancel["command_type"] == "cancel"
        assert pending_cancel["exchange"] == "paper"
        assert pending_cancel["mode"] == "paper"
        assert pending_cancel["instrument"] == "BTC-USD"
        assert pending_cancel["plan_public_id"] == plan["public_id"]

    async def test_recover_cancel_requested_without_params_symbol_uses_durable_child_lineage(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Missing params.native_instrument on cancel_requested still cancels proven linked child.

        Given: a cancel_requested paper bracket missing params.native_instrument but linked to
            a durable create TradeCommand for BTC-USD, plus an active protective plan with a
            linked child whose source twin was revoked,
        When: _recover_plans and _resolve_stranded_cancel_instrument run,
        Then: the stranded cancel resolves BTC-USD from the durable create command, invalid or
            failing lookups fail closed without emitting, and the active linked plan stays
            child-tracked without tick routing.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="BTC-USD",
                source_exchange="kraken",
                create_source_twin=False,
            ),
        )
        child_cid = f"child-nonative-{uuid7().hex[:8]}"
        cancel_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                status="cancel_requested",
                params={
                    "native_instrument": None,
                    "sl_price": 95.0,
                    "child_client_order_ids": [child_cid],
                },
            ),
        )
        active_child_cid = f"child-active-{uuid7().hex[:8]}"
        active_plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="trailing_stop",
                status="active",
                params={
                    "native_instrument": "BTC-USD",
                    "trailing_pct": 5.0,
                    "min_lock_pct": 0.0,
                    "entry_price": 100.0,
                    "child_client_order_ids": [active_child_cid],
                },
            ),
        )
        now = _now()
        await routing_repo.insert_trade_command(
            {
                "command_type": "create",
                "shard_key": cancel_plan["shard_key"],
                "exchange": "paper",
                "instrument": "BTC-USD",
                "mode": "paper",
                "strategy_id": "bracket",
                "client_order_id": child_cid,
                "venue_client_id": child_cid,
                "side": "sell",
                "order_type": "market",
                "quantity": 1.0,
                "price": None,
                "leverage": None,
                "reduce_only": True,
                "status": TradeCommandStatusEnum.DISPATCHED,
                "created_at": now,
                "correlation_id": cancel_plan["public_id"],
                "session_id": f"sess-{uuid7().hex[:8]}",
                "sequence_id": 1,
                "timestamp": now,
                "wallet_public_id": cancel_plan["wallet_public_id"] or "",
                "operator_public_id": cancel_plan["operator_public_id"],
                "user_public_id": None,
                "plan_public_id": cancel_plan["public_id"],
                "exchange_order_id": "paper-ord-2",
                "idempotency_key": f"idem-create-{uuid7().hex}",
                "supersedes_command_id": None,
                "source_surface": "strategy",
            }
        )

        service = _make_service(routing_repo)
        await service._recover_plans()

        pending_cancel = await routing_repo.get_pending_cancel_command_for_client_order_id(
            child_cid, _now()
        )
        assert pending_cancel is not None
        assert pending_cancel["instrument"] == "BTC-USD"

        assert active_plan["public_id"] in service.plans
        assert service._client_order_id_index[active_child_cid] == active_plan["public_id"]
        assert service._runtime_symbol_index == {}

        service._registered_symbol_keys[active_plan["public_id"]] = "kraken:BTC-USD"
        service._runtime_symbol_index["kraken:BTC-USD"] = {active_plan["public_id"]}
        service._register_child_tracking_plan(active_plan, TrailingStopEvaluator())
        assert service._runtime_symbol_index == {}

        assert (
            await service._resolve_stranded_cancel_instrument(cancel_plan, "missing-child", None)
            is None
        )
        broken_service = _make_service(routing_repo)
        broken_service.repository = AsyncMock()
        broken_service.repository.get_active_create_command_by_client_order_id = AsyncMock(
            side_effect=RuntimeError("lookup failed")
        )
        assert (
            await broken_service._resolve_stranded_cancel_instrument(cancel_plan, child_cid, None)
            is None
        )
        broken_service.repository.get_plan_public_ids_for_client_order_ids = AsyncMock(
            return_value={child_cid: cancel_plan["public_id"]}
        )
        broken_service.repository.has_pending_cancel_command = AsyncMock(return_value=False)
        broken_service.repository.get_pending_cancel_command_for_client_order_id = AsyncMock(
            return_value=None
        )
        broken_service.repository.insert_trade_command = AsyncMock()
        await broken_service._reemit_single_stranded_cancel(
            cancel_plan, child_cid, None, cancel_plan["public_id"], now
        )
        broken_service.repository.insert_trade_command.assert_not_awaited()

    @pytest.mark.parametrize("plan_type", ["bracket", "trailing_stop"])
    @pytest.mark.parametrize(
        "bad_params",
        [
            {"sl_price": 95.0, "trailing_pct": 5.0, "entry_price": 100.0},
            {
                "native_instrument": None,
                "sl_price": 95.0,
                "trailing_pct": 5.0,
                "entry_price": 100.0,
            },
            {
                "native_instrument": "  ",
                "sl_price": 95.0,
                "trailing_pct": 5.0,
                "entry_price": 100.0,
            },
            {"native_instrument": 123, "sl_price": 95.0, "trailing_pct": 5.0, "entry_price": 100.0},
            {
                "native_instrument": ["BTC-USD"],
                "sl_price": 95.0,
                "trailing_pct": 5.0,
                "entry_price": 100.0,
            },
        ],
        ids=["missing", "null", "blank", "int", "list"],
    )
    async def test_recover_fails_armed_plan_with_missing_or_invalid_native_instrument(
        self,
        routing_repo: SQLAlchemyRepository,
        plan_type: str,
        bad_params: dict[str, Any],
    ) -> None:
        """Armed tick-routed plans with missing/null/non-string native_instrument fail explicitly.

        Given: an armed paper bracket or trailing_stop whose params omit or corrupt
            native_instrument while an active kraken BTC-USD source twin exists,
        When: PlanExecutorService._recover_plans runs and a breaching live tick arrives,
        Then: the plan transitions to FAILED with invalid_plan_native_instrument, is not
            registered or indexed, and emits zero commands (never instrument='None').
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type=plan_type,
                params=dict(bad_params),
            ),
        )
        service = _make_service(routing_repo)
        await service._recover_plans()

        reloaded = await routing_repo.get_execution_plan(plan["public_id"], as_of=_now())
        assert reloaded is not None
        assert reloaded["status"] == ExecutionPlanStatusEnum.FAILED
        assert reloaded["last_error"] is not None
        assert reloaded["last_error"].startswith("invalid_plan_native_instrument:")
        assert plan["public_id"] not in service.plans
        assert service._runtime_symbol_index == {}

        await service._handle_tick(
            "market.kraken.BTC-USD.ticks",
            _make_tick(exchange="kraken", instrument="BTC-USD", last=50.0),
        )
        async with routing_repo.session() as session:
            cmds = list((await session.execute(select(TradeCommand))).scalars().all())
        assert cmds == []

    async def test_register_plan_rejects_mismatched_native_instrument_against_tick_route(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Direct _register_plan refuses a plan whose params.native_instrument disagrees with route.

        Given: a paper bracket missing params.native_instrument paired with a BTC-USD tick route,
        When: _register_plan is called directly,
        Then: ValueError is raised with invalid_plan_native_instrument.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(native_symbol="BTC-USD", source_exchange="kraken"),
        )
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                params={"sl_price": 95.0},
            ),
        )
        service = _make_service(routing_repo)
        route = ResolvedPlanTickRoute(
            tick_exchange="kraken",
            native_instrument="BTC-USD",
            route_key="kraken:BTC-USD",
            execution_exchange="paper",
            mode="paper",
            source_exchange="kraken",
        )
        with pytest.raises(ValueError, match="invalid_plan_native_instrument"):
            service._register_plan(plan, BracketEvaluator(), tick_route=route)

    async def test_recover_cancel_requested_refused_settlement_reload_without_native_recovers_child(
        self, routing_repo: SQLAlchemyRepository
    ) -> None:
        """Refused settlement fallback reloads unstamped CANCEL_REQUESTED and recovers child cancel.

        Given: an unstamped cancel_requested paper bracket whose preliminary safe-unplaced check
            passes, locked settlement declines, and the still-cancel_requested reload has no
            params.native_instrument while its durable child create command reached the venue
            with instrument BTC-USD and no pending cancel exists,
        When: PlanExecutorService._recover_plans runs,
        Then: fallback clears stale candidates, normalizes reloaded native_instrument to None,
            resolves BTC-USD from the durable linked create command, and emits one venue cancel.
        """
        seeded = await _seed_symbol_and_instruments(
            routing_repo,
            PaperInstrumentSpec(
                native_symbol="BTC-USD",
                source_exchange="kraken",
                create_source_twin=False,
            ),
        )
        child_cid = f"child-reload-{uuid7().hex[:8]}"
        plan = await _insert_plan(
            routing_repo,
            PlanSeedSpec(
                instrument_public_id=seeded["paper_inst_id"],
                exchange="paper",
                mode="paper",
                plan_type="bracket",
                status="cancel_requested",
                params={
                    "native_instrument": None,
                    "sl_price": 95.0,
                    "child_client_order_ids": [child_cid],
                },
            ),
        )
        now = _now()
        await routing_repo.insert_trade_command(
            {
                "command_type": "create",
                "shard_key": plan["shard_key"],
                "exchange": "paper",
                "instrument": "BTC-USD",
                "mode": "paper",
                "strategy_id": "bracket",
                "client_order_id": child_cid,
                "venue_client_id": child_cid,
                "side": "sell",
                "order_type": "market",
                "quantity": 1.0,
                "price": None,
                "leverage": None,
                "reduce_only": True,
                "status": TradeCommandStatusEnum.DISPATCHED,
                "created_at": now,
                "correlation_id": plan["public_id"],
                "session_id": f"sess-{uuid7().hex[:8]}",
                "sequence_id": 1,
                "timestamp": now,
                "wallet_public_id": plan["wallet_public_id"] or "",
                "operator_public_id": plan["operator_public_id"],
                "user_public_id": None,
                "plan_public_id": plan["public_id"],
                "exchange_order_id": "paper-venue-99",
                "idempotency_key": f"idem-create-{uuid7().hex}",
                "supersedes_command_id": None,
                "source_surface": "strategy",
            }
        )
        service = _make_service(routing_repo)
        with (
            patch.object(
                service,
                "_safe_unplaced_stranded_candidates",
                AsyncMock(return_value={child_cid: MagicMock()}),
            ),
            patch.object(service, "_settle_safe_unplaced_plan", AsyncMock(return_value=False)),
        ):
            await service._recover_plans()

        pending_cancel = await routing_repo.get_pending_cancel_command_for_client_order_id(
            child_cid, _now()
        )
        assert pending_cancel is not None
        assert pending_cancel["command_type"] == "cancel"
        assert pending_cancel["exchange"] == "paper"
        assert pending_cancel["mode"] == "paper"
        assert pending_cancel["instrument"] == "BTC-USD"
        assert pending_cancel["exchange_order_id"] == "paper-venue-99"
        assert pending_cancel["status"] == TradeCommandStatusEnum.CREATED
        assert pending_cancel["plan_public_id"] == plan["public_id"]
