"""Repository for backtest data operations.

Handles CRUD for backtest runs, events, signals, trades, equity points,
and results. All reads accept as_of for temporal queries. Write operations
use SCD2 close-and-insert for mutable state (BacktestRun status),
append-only for immutable data (events, signals, trades, equity).
"""

from contextlib import asynccontextmanager
from datetime import datetime
from typing import Any
from typing import cast

from sqlalchemy import and_
from sqlalchemy import select
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.ext.asyncio import async_sessionmaker

from snapper.core.types import OrderExchange
from snapper.data.models import BacktestComparison
from snapper.data.models import BacktestEquityPoint
from snapper.data.models import BacktestEvent
from snapper.data.models import BacktestResult
from snapper.data.models import BacktestRun
from snapper.data.models import BacktestSignal
from snapper.data.models import BacktestTrade
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.models import where_current_revision
from snapper.data.repository import where_active
from snapper.data.repository_types import BacktestComparisonInsertRow
from snapper.data.repository_types import BacktestComparisonRow
from snapper.data.repository_types import BacktestEquityPointInsertRow
from snapper.data.repository_types import BacktestEquityPointRow
from snapper.data.repository_types import BacktestEventInsertRow
from snapper.data.repository_types import BacktestEventRow
from snapper.data.repository_types import BacktestResultInsertRow
from snapper.data.repository_types import BacktestResultRow
from snapper.data.repository_types import BacktestRunInsertRow
from snapper.data.repository_types import BacktestRunRow
from snapper.data.repository_types import BacktestSignalInsertRow
from snapper.data.repository_types import BacktestSignalRow
from snapper.data.repository_types import BacktestTradeInsertRow
from snapper.data.repository_types import BacktestTradeRow


def _run_revision(
    existing: BacktestRun, new_status: str, bus_time: datetime, session_id: str, sequence_id: int
) -> BacktestRun:
    """Carry the entire run configuration through a status transition.

    Args:
        existing: Run revision being closed.
        new_status: Status of the new revision.
        bus_time: Start of the new revision.
        session_id: Producing session.
        sequence_id: Producer sequence number.

    Returns:
        Unpersisted revision retaining the existing lifecycle details.
    """
    return BacktestRun(
        public_id=existing.public_id,
        wallet_public_id=existing.wallet_public_id,
        operator_public_id=existing.operator_public_id,
        strategy_name=existing.strategy_name,
        strategy_params=existing.strategy_params,
        instrument_public_id=existing.instrument_public_id,
        exchange=existing.exchange,
        mode=existing.mode,
        timeframe=existing.timeframe,
        start_date=existing.start_date,
        end_date=existing.end_date,
        initial_cash=existing.initial_cash,
        status=new_status,
        execution_mode=existing.execution_mode,
        fill_model=existing.fill_model,
        slippage_bps=existing.slippage_bps,
        commission_bps=existing.commission_bps,
        config_hash=existing.config_hash,
        target_execution_exchange=existing.target_execution_exchange,
        created_by_user_id=existing.created_by_user_id,
        started_at=existing.started_at,
        completed_at=existing.completed_at,
        error=existing.error,
        process_name=existing.process_name,
        session_id=session_id,
        sequence_id=sequence_id,
        timestamp=bus_time,
    )


def _run_to_dict(row: BacktestRun, native_symbol: str | None = None) -> BacktestRunRow:
    """Project a BacktestRun ORM row into the TypedDict shape.

    ``native_symbol`` is the resolved instrument ticker (joined via
    ``Instrument`` + ``Symbol``) when the caller does the lookup; left
    ``None`` for paths that only have the ORM row and no joined symbol
    (e.g. fresh insert returns).
    """
    return BacktestRunRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        wallet_public_id=row.wallet_public_id,
        operator_public_id=row.operator_public_id,
        strategy_name=row.strategy_name,
        strategy_params=row.strategy_params,
        instrument_public_id=row.instrument_public_id,
        instrument=native_symbol,
        exchange=row.exchange,
        mode=row.mode,
        timeframe=row.timeframe,
        start_date=row.start_date,
        end_date=row.end_date,
        initial_cash=row.initial_cash,
        status=row.status,
        execution_mode=row.execution_mode,
        fill_model=row.fill_model,
        slippage_bps=row.slippage_bps,
        commission_bps=row.commission_bps,
        config_hash=row.config_hash,
        target_execution_exchange=cast("OrderExchange | None", row.target_execution_exchange),
        created_by_user_id=row.created_by_user_id,
        started_at=row.started_at,
        completed_at=row.completed_at,
        error=row.error,
        process_name=row.process_name,
    )


def _event_to_dict(row: BacktestEvent) -> BacktestEventRow:
    """Project a BacktestEvent ORM row into the TypedDict shape."""
    return BacktestEventRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        run_public_id=row.run_public_id,
        event_type=row.event_type,
        detail=row.detail,
    )


def _result_to_dict(row: BacktestResult) -> BacktestResultRow:
    """Project a BacktestResult ORM row into the TypedDict shape.

    Carries the 8 advanced-metric columns — legacy rows written
    before these columns existed have all 8 as ``None`` but the 5
    promoted values remain reachable via ``extra_metrics`` for
    read-side fallback at the route layer (see ``backtest_routes.py``
    inline-result projection).
    """
    return BacktestResultRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        run_public_id=row.run_public_id,
        total_trades=row.total_trades,
        winning_trades=row.winning_trades,
        losing_trades=row.losing_trades,
        total_pnl=row.total_pnl,
        max_drawdown=row.max_drawdown,
        sharpe_ratio=row.sharpe_ratio,
        win_rate=row.win_rate,
        profit_factor=row.profit_factor,
        final_equity=row.final_equity,
        max_equity=row.max_equity,
        sortino_ratio=row.sortino_ratio,
        cagr=row.cagr,
        calmar_ratio=row.calmar_ratio,
        expectancy=row.expectancy,
        avg_trade_pnl=row.avg_trade_pnl,
        max_drawdown_duration_seconds=row.max_drawdown_duration_seconds,
        exposure_ratio=row.exposure_ratio,
        turnover_ratio=row.turnover_ratio,
        extra_metrics=row.extra_metrics,
    )


def _signal_to_dict(row: BacktestSignal) -> BacktestSignalRow:
    """Project a BacktestSignal ORM row into the TypedDict shape."""
    return BacktestSignalRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        run_public_id=row.run_public_id,
        signal_time=row.signal_time,
        signal_type=row.signal_type,
        instrument=row.instrument,
        price=row.price,
        indicators=row.indicators,
    )


def _trade_to_dict(row: BacktestTrade) -> BacktestTradeRow:
    """Project a BacktestTrade ORM row into the TypedDict shape."""
    return BacktestTradeRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        run_public_id=row.run_public_id,
        executed_at=row.executed_at,
        instrument=row.instrument,
        side=row.side,
        quantity=row.quantity,
        price=row.price,
        fee=row.fee,
        pnl=row.pnl,
        position_after=row.position_after,
        signal_public_id=row.signal_public_id,
    )


def _equity_to_dict(row: BacktestEquityPoint) -> BacktestEquityPointRow:
    """Project a BacktestEquityPoint ORM row into the TypedDict shape."""
    return BacktestEquityPointRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        run_public_id=row.run_public_id,
        point_time=row.point_time,
        equity=row.equity,
        cash=row.cash,
        position_value=row.position_value,
        drawdown=row.drawdown,
    )


class BacktestRepository:
    """Async repository for backtest data operations.

    Shares the session factory from the main SQLAlchemyRepository
    so all backtest operations use the same connection pool and
    transaction isolation.
    """

    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        """Initialize with a session factory.

        Args:
            session_factory: Async session maker from SQLAlchemyRepository.
        """
        self._session_factory = session_factory

    @asynccontextmanager
    async def session(self) -> Any:
        """Yield a transactional async session."""
        async with self._session_factory() as s:
            yield s

    async def create_run(
        self,
        row: BacktestRunInsertRow,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> tuple[int, str]:
        """Insert a new backtest run in pending state.

        Args:
            row: Run insert payload.
            bus_time: Bus time for temporal tracking.
            session_id: Producer session ID.
            sequence_id: Monotonic sequence counter.

        Returns:
            Tuple of (id, public_id).
        """
        async with self.session() as s:
            run = BacktestRun(
                wallet_public_id=row["wallet_public_id"],
                operator_public_id=row.get("operator_public_id"),
                strategy_name=row["strategy_name"],
                strategy_params=row.get("strategy_params", {}),
                instrument_public_id=row["instrument_public_id"],
                exchange=row["exchange"],
                mode=row.get("mode", "paper"),
                timeframe=row["timeframe"],
                start_date=row["start_date"],
                end_date=row["end_date"],
                initial_cash=row.get("initial_cash", 10000.0),
                status=row.get("status", "pending"),
                execution_mode=row.get("execution_mode", "direct_db"),
                fill_model=row.get("fill_model", "market"),
                slippage_bps=row.get("slippage_bps", 0.0),
                commission_bps=row.get("commission_bps", 0.0),
                config_hash=row.get("config_hash"),
                target_execution_exchange=row.get("target_execution_exchange"),
                created_by_user_id=row.get("created_by_user_id"),
                process_name=row.get("process_name"),
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
            s.add(run)
            await s.commit()
            await s.refresh(run)
            return run.id, run.public_id

    async def get_run(self, public_id: str, as_of: datetime) -> BacktestRunRow | None:
        """Retrieve a backtest run by public_id.

        Joins ``Instrument`` + ``Symbol`` so the returned row carries
        the resolved ``instrument`` ticker (native symbol) for UI
        rendering — frontend lists no longer need a per-row exchange
        lookup to display the strategy / instrument pair.

        Args:
            public_id: Run public identifier.
            as_of: Bus time for temporal query.

        Returns:
            Run row or None.
        """
        async with self.session() as s:
            result = await s.execute(
                select(BacktestRun, Symbol.native_symbol)
                .outerjoin(
                    Instrument,
                    and_(
                        BacktestRun.instrument_public_id == Instrument.public_id,
                        *where_active(Instrument, as_of),
                    ),
                )
                .outerjoin(
                    Symbol,
                    and_(
                        Instrument.symbol_public_id == Symbol.public_id,
                        *where_active(Symbol, as_of),
                    ),
                )
                .where(
                    BacktestRun.public_id == public_id,
                    *where_active(BacktestRun, as_of),
                )
            )
            row = result.first()
            if row is None:
                return None
            run, native_symbol = row
            return _run_to_dict(run, native_symbol=native_symbol)

    async def list_runs(
        self,
        as_of: datetime,
        wallet_public_id: str | None = None,
        strategy: str | None = None,
        status: str | None = None,
        config_hash: str | None = None,
        limit: int = 50,
        offset: int = 0,
    ) -> list[BacktestRunRow]:
        """List backtest runs with optional filters.

        Args:
            as_of: Bus time for temporal query.
            wallet_public_id: Optional wallet filter.
            strategy: Optional strategy_name filter.
            status: Optional status filter.
            config_hash: Optional pairing-stable hash filter
                selects runs with the same ``compute_fingerprint(
                config, for_pairing=True)`` digest for auto-pair UI.
            limit: Max rows to return.
            offset: Rows to skip.

        Returns:
            List of run rows.
        """
        async with self.session() as s:
            conditions = list(where_active(BacktestRun, as_of))
            if wallet_public_id is not None:
                conditions.append(BacktestRun.wallet_public_id == wallet_public_id)
            if strategy is not None:
                conditions.append(BacktestRun.strategy_name == strategy)
            if status is not None:
                conditions.append(BacktestRun.status == status)
            if config_hash is not None:
                conditions.append(BacktestRun.config_hash == config_hash)
            result = await s.execute(
                select(BacktestRun, Symbol.native_symbol)
                .outerjoin(
                    Instrument,
                    and_(
                        BacktestRun.instrument_public_id == Instrument.public_id,
                        *where_active(Instrument, as_of),
                    ),
                )
                .outerjoin(
                    Symbol,
                    and_(
                        Instrument.symbol_public_id == Symbol.public_id,
                        *where_active(Symbol, as_of),
                    ),
                )
                .where(*conditions)
                .order_by(BacktestRun.timestamp.desc())
                .limit(limit)
                .offset(offset)
            )
            return [_run_to_dict(run, native_symbol=sym) for run, sym in result.all()]

    async def record_launch_failure(
        self, public_id: str, bus_time: datetime, session_id: str, sequence_id: int, error: str
    ) -> BacktestRunRow | None:
        """Fail a pending launch or return the revision already owned by the runner.

        A fast runner can commit its outcome during the launcher's grace period.
        Claim only the still-open pending revision in the write itself. A clock
        adjustment must never make a historical pending revision writable again.

        Args:
            public_id: Run identifier.
            bus_time: Failure time, at least the creation time.
            session_id: Launcher's session.
            sequence_id: Launcher's sequence number.
            error: Launch diagnostic.

        Returns:
            The runner's revision if it has already taken over. Returns None
            for a launch failure or a missing run.
        """
        current = (
            BacktestRun.public_id == public_id,
            where_current_revision(BacktestRun.known_to),
        )
        async with self.session() as s:
            pending = await s.scalar(
                update(BacktestRun)
                .where(*current, BacktestRun.status == "pending")
                .values(known_to=bus_time)
                .returning(BacktestRun)
            )
            if pending is not None:
                failed = _run_revision(pending, "failed", bus_time, session_id, sequence_id)
                failed.error = error
                s.add(failed)
                await s.commit()
                return None
            timestamp = await s.scalar(select(BacktestRun.timestamp).where(*current))
        if timestamp is None:
            return None
        return await self.get_run(public_id, as_of=timestamp)

    async def update_run_status(
        self,
        public_id: str,
        new_status: str,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
        error: str | None = None,
        started_at: datetime | None = None,
        completed_at: datetime | None = None,
    ) -> int | None:
        """SCD2 close-and-insert for run status transition.

        Args:
            public_id: Run to update.
            new_status: Target status.
            bus_time: Bus time for SCD2 operation.
            session_id: Producer session ID.
            sequence_id: Sequence counter.
            error: Optional error message (for failed status).
            started_at: Optional start timestamp.
            completed_at: Optional completion timestamp.

        Returns:
            New row id, or None if run not found.
        """
        async with self.session() as s:
            existing = (
                (
                    await s.execute(
                        select(BacktestRun)
                        .where(
                            BacktestRun.public_id == public_id,
                            *where_active(BacktestRun, bus_time),
                        )
                        .with_for_update()
                    )
                )
                .scalars()
                .first()
            )
            if existing is None:
                return None
            await s.execute(
                update(BacktestRun).where(BacktestRun.id == existing.id).values(known_to=bus_time)
            )
            new_row = _run_revision(existing, new_status, bus_time, session_id, sequence_id)
            new_row.started_at = started_at or existing.started_at
            new_row.completed_at = completed_at or existing.completed_at
            new_row.error = error if error is not None else existing.error
            s.add(new_row)
            await s.commit()
            await s.refresh(new_row)
            return new_row.id

    async def insert_event(
        self,
        row: BacktestEventInsertRow,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> str:
        """Insert an append-only backtest event.

        Args:
            row: Event insert payload.
            bus_time: Bus time.
            session_id: Producer session ID.
            sequence_id: Sequence counter.

        Returns:
            Public ID of the new event.
        """
        async with self.session() as s:
            event = BacktestEvent(
                run_public_id=row["run_public_id"],
                event_type=row["event_type"],
                detail=row.get("detail", {}),
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
            s.add(event)
            await s.commit()
            await s.refresh(event)
            return event.public_id

    async def insert_signals_batch(
        self,
        rows: list[BacktestSignalInsertRow],
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> None:
        """Batch-insert backtest signals.

        Args:
            rows: Signal insert payloads.
            bus_time: Bus time.
            session_id: Producer session ID.
            sequence_id: Base sequence counter (incremented per row).
        """
        async with self.session() as s:
            for i, row in enumerate(rows):
                s.add(
                    BacktestSignal(
                        public_id=row["public_id"],
                        run_public_id=row["run_public_id"],
                        signal_time=row["signal_time"],
                        signal_type=row["signal_type"],
                        instrument=row["instrument"],
                        price=row["price"],
                        indicators=row.get("indicators", {}),
                        session_id=session_id,
                        sequence_id=sequence_id + i,
                        timestamp=bus_time,
                    )
                )
            await s.commit()

    async def insert_trades_batch(
        self,
        rows: list[BacktestTradeInsertRow],
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> None:
        """Batch-insert backtest trades.

        Args:
            rows: Trade insert payloads.
            bus_time: Bus time.
            session_id: Producer session ID.
            sequence_id: Base sequence counter.
        """
        async with self.session() as s:
            for i, row in enumerate(rows):
                s.add(
                    BacktestTrade(
                        run_public_id=row["run_public_id"],
                        executed_at=row["executed_at"],
                        instrument=row["instrument"],
                        side=row["side"],
                        quantity=row["quantity"],
                        price=row["price"],
                        fee=row.get("fee", 0.0),
                        pnl=row.get("pnl"),
                        position_after=row.get("position_after", 0.0),
                        signal_public_id=row["signal_public_id"],
                        session_id=session_id,
                        sequence_id=sequence_id + i,
                        timestamp=bus_time,
                    )
                )
            await s.commit()

    async def insert_equity_points_batch(
        self,
        rows: list[BacktestEquityPointInsertRow],
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> None:
        """Batch-insert equity curve data points.

        Args:
            rows: Equity point insert payloads.
            bus_time: Bus time.
            session_id: Producer session ID.
            sequence_id: Base sequence counter.
        """
        async with self.session() as s:
            for i, row in enumerate(rows):
                s.add(
                    BacktestEquityPoint(
                        run_public_id=row["run_public_id"],
                        point_time=row["point_time"],
                        equity=row["equity"],
                        cash=row["cash"],
                        position_value=row.get("position_value", 0.0),
                        drawdown=row.get("drawdown", 0.0),
                        session_id=session_id,
                        sequence_id=sequence_id + i,
                        timestamp=bus_time,
                    )
                )
            await s.commit()

    async def insert_result(
        self,
        row: BacktestResultInsertRow,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> str:
        """Insert aggregate backtest result metrics.

        Args:
            row: Result insert payload.
            bus_time: Bus time.
            session_id: Producer session ID.
            sequence_id: Sequence counter.

        Returns:
            Public ID of the result row.
        """
        async with self.session() as s:
            result = BacktestResult(
                run_public_id=row["run_public_id"],
                total_trades=row.get("total_trades", 0),
                winning_trades=row.get("winning_trades", 0),
                losing_trades=row.get("losing_trades", 0),
                total_pnl=row.get("total_pnl", 0.0),
                max_drawdown=row.get("max_drawdown", 0.0),
                sharpe_ratio=row.get("sharpe_ratio"),
                win_rate=row.get("win_rate"),
                profit_factor=row.get("profit_factor"),
                final_equity=row.get("final_equity", 0.0),
                max_equity=row.get("max_equity", 0.0),
                sortino_ratio=row.get("sortino_ratio"),
                cagr=row.get("cagr"),
                calmar_ratio=row.get("calmar_ratio"),
                expectancy=row.get("expectancy"),
                avg_trade_pnl=row.get("avg_trade_pnl"),
                max_drawdown_duration_seconds=row.get("max_drawdown_duration_seconds"),
                exposure_ratio=row.get("exposure_ratio"),
                turnover_ratio=row.get("turnover_ratio"),
                extra_metrics=row.get("extra_metrics", {}),
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
            s.add(result)
            await s.commit()
            await s.refresh(result)
            return result.public_id

    async def get_signals(
        self,
        run_public_id: str,
        as_of: datetime,
        limit: int = 1000,
        offset: int = 0,
    ) -> list[BacktestSignalRow]:
        """Retrieve signals for a backtest run.

        Args:
            run_public_id: Run to query.
            as_of: Bus time for temporal query.
            limit: Max rows.
            offset: Skip rows.

        Returns:
            List of signal rows ordered by signal_time.
        """
        async with self.session() as s:
            rows = (
                (
                    await s.execute(
                        select(BacktestSignal)
                        .where(
                            BacktestSignal.run_public_id == run_public_id,
                            *where_active(BacktestSignal, as_of),
                        )
                        .order_by(BacktestSignal.signal_time)
                        .limit(limit)
                        .offset(offset)
                    )
                )
                .scalars()
                .all()
            )
            return [_signal_to_dict(r) for r in rows]

    async def get_trades(
        self,
        run_public_id: str,
        as_of: datetime,
        limit: int = 1000,
        offset: int = 0,
    ) -> list[BacktestTradeRow]:
        """Retrieve trades for a backtest run.

        Args:
            run_public_id: Run to query.
            as_of: Bus time for temporal query.
            limit: Max rows.
            offset: Skip rows.

        Returns:
            List of trade rows ordered by executed_at.
        """
        async with self.session() as s:
            rows = (
                (
                    await s.execute(
                        select(BacktestTrade)
                        .where(
                            BacktestTrade.run_public_id == run_public_id,
                            *where_active(BacktestTrade, as_of),
                        )
                        .order_by(BacktestTrade.executed_at)
                        .limit(limit)
                        .offset(offset)
                    )
                )
                .scalars()
                .all()
            )
            return [_trade_to_dict(r) for r in rows]

    async def get_equity_points(
        self,
        run_public_id: str,
        as_of: datetime,
        limit: int | None = None,
        after: datetime | None = None,
    ) -> list[BacktestEquityPointRow]:
        """Retrieve equity curve for a backtest run, ordered ascending by point_time.

        Pagination model: forward cursor on point_time. Pass ``after`` set to the
        last seen ``point_time`` of the previous page to fetch the next slice.

        Args:
            run_public_id: Run to query.
            as_of: Bus time for temporal query.
            limit: Maximum points to return (None = unbounded).
            after: Cursor — return only points strictly greater than this
                timestamp (exclusive). Combined with ASC ordering and LIMIT
                this gives correct forward pagination.

        Returns:
            List of equity points ordered by point_time ascending.
        """
        async with self.session() as s:
            stmt = (
                select(BacktestEquityPoint)
                .where(
                    BacktestEquityPoint.run_public_id == run_public_id,
                    *where_active(BacktestEquityPoint, as_of),
                )
                .order_by(BacktestEquityPoint.point_time)
            )
            if after is not None:
                stmt = stmt.where(BacktestEquityPoint.point_time > after)
            if limit is not None:
                stmt = stmt.limit(limit)
            rows = (await s.execute(stmt)).scalars().all()
            return [_equity_to_dict(r) for r in rows]

    async def get_result(
        self,
        run_public_id: str,
        as_of: datetime,
    ) -> BacktestResultRow | None:
        """Retrieve aggregate result for a backtest run.

        Args:
            run_public_id: Run to query.
            as_of: Bus time for temporal query.

        Returns:
            Result row or None.
        """
        async with self.session() as s:
            row = (
                (
                    await s.execute(
                        select(BacktestResult).where(
                            BacktestResult.run_public_id == run_public_id,
                            *where_active(BacktestResult, as_of),
                        )
                    )
                )
                .scalars()
                .first()
            )
            if row is None:
                return None
            return _result_to_dict(row)

    async def get_events(
        self,
        run_public_id: str,
        as_of: datetime,
    ) -> list[BacktestEventRow]:
        """Retrieve events for a backtest run.

        Args:
            run_public_id: Run to query.
            as_of: Bus time for temporal query.

        Returns:
            List of event rows ordered by timestamp.
        """
        async with self.session() as s:
            rows = (
                (
                    await s.execute(
                        select(BacktestEvent)
                        .where(
                            BacktestEvent.run_public_id == run_public_id,
                            *where_active(BacktestEvent, as_of),
                        )
                        .order_by(BacktestEvent.timestamp)
                    )
                )
                .scalars()
                .all()
            )
            return [_event_to_dict(r) for r in rows]

    async def reconcile_stale_runs(
        self,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> int:
        """Mark stale running/pending/cancel_requested runs as failed.

        Called at boot time to clean up orphaned runs from a previous
        crash. Any run in a non-terminal state is assumed orphaned.

        Args:
            bus_time: Current bus time for SCD2 transitions.
            session_id: Producer session ID.
            sequence_id: Base sequence counter.

        Returns:
            Number of runs transitioned to failed.
        """
        async with self.session() as s:
            stale_statuses = ("pending", "running", "cancel_requested")
            conditions = list(where_active(BacktestRun, bus_time))
            conditions.append(BacktestRun.status.in_(stale_statuses))
            stale_rows = (await s.execute(select(BacktestRun).where(*conditions))).scalars().all()
            if not stale_rows:
                return 0

        count = 0
        for row in stale_rows:
            result = await self.update_run_status(
                public_id=row.public_id,
                new_status="failed",
                bus_time=bus_time,
                session_id=session_id,
                sequence_id=sequence_id + count,
                error="Orphaned run — process terminated before completion",
            )
            if result is not None:
                count += 1
        return count

    async def create_comparison(
        self,
        row: BacktestComparisonInsertRow,
        bus_time: datetime,
        session_id: str,
        sequence_id: int,
    ) -> tuple[int, str]:
        """Insert a new backtest_comparisons row.

        Caller is responsible for pair normalisation ((min, max) by
        lexical public_id) before calling.
        """
        async with self.session() as s:
            comparison = BacktestComparison(
                wallet_public_id=row["wallet_public_id"],
                operator_public_id=row.get("operator_public_id"),
                created_by_user_id=row.get("created_by_user_id"),
                run_a_public_id=row["run_a_public_id"],
                run_b_public_id=row["run_b_public_id"],
                config_hash=row.get("config_hash"),
                pairing_mode=row["pairing_mode"],
                anchor_run_public_id=row.get("anchor_run_public_id"),
                session_id=session_id,
                sequence_id=sequence_id,
                timestamp=bus_time,
            )
            s.add(comparison)
            await s.commit()
            await s.refresh(comparison)
            return comparison.id, comparison.public_id

    async def get_comparison_by_pair(
        self,
        run_a_public_id: str,
        run_b_public_id: str,
        wallet_public_id: str,
        as_of: datetime,
    ) -> BacktestComparisonRow | None:
        """Return the active comparison row for a normalised (A, B) pair.

        Used by the duplicate-submit idempotency check — returns the
        existing row so the handler can respond with 200 + existing
        public_id instead of raising a unique-index violation.
        """
        async with self.session() as s:
            row = (
                (
                    await s.execute(
                        select(BacktestComparison).where(
                            BacktestComparison.wallet_public_id == wallet_public_id,
                            BacktestComparison.run_a_public_id == run_a_public_id,
                            BacktestComparison.run_b_public_id == run_b_public_id,
                            *where_active(BacktestComparison, as_of),
                        )
                    )
                )
                .scalars()
                .first()
            )
            if row is None:
                return None
            return _comparison_to_dict(row)

    async def get_comparison(self, public_id: str, as_of: datetime) -> BacktestComparisonRow | None:
        """Return a comparison by public_id at bus time."""
        async with self.session() as s:
            row = (
                (
                    await s.execute(
                        select(BacktestComparison).where(
                            BacktestComparison.public_id == public_id,
                            *where_active(BacktestComparison, as_of),
                        )
                    )
                )
                .scalars()
                .first()
            )
            if row is None:
                return None
            return _comparison_to_dict(row)

    async def list_comparisons(
        self,
        as_of: datetime,
        wallet_public_id: str,
        limit: int = 20,
        offset: int = 0,
    ) -> list[BacktestComparisonRow]:
        """List recent comparisons for a wallet, newest first."""
        async with self.session() as s:
            rows = (
                (
                    await s.execute(
                        select(BacktestComparison)
                        .where(
                            BacktestComparison.wallet_public_id == wallet_public_id,
                            *where_active(BacktestComparison, as_of),
                        )
                        .order_by(BacktestComparison.timestamp.desc())
                        .limit(limit)
                        .offset(offset)
                    )
                )
                .scalars()
                .all()
            )
            return [_comparison_to_dict(r) for r in rows]


def _comparison_to_dict(row: BacktestComparison) -> BacktestComparisonRow:
    """Project a BacktestComparison ORM row into the TypedDict shape."""
    return BacktestComparisonRow(
        public_id=row.public_id,
        timestamp=row.timestamp,
        session_id=row.session_id,
        sequence_id=row.sequence_id,
        wallet_public_id=row.wallet_public_id,
        operator_public_id=row.operator_public_id,
        created_by_user_id=row.created_by_user_id,
        run_a_public_id=row.run_a_public_id,
        run_b_public_id=row.run_b_public_id,
        config_hash=row.config_hash,
        pairing_mode=row.pairing_mode,
        anchor_run_public_id=row.anchor_run_public_id,
    )
