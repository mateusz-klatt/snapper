"""Host-run operator CLI for plane-scoped ``candles`` retention.

Candle retention is deliberately an operator command, not a policy tuple
on the in-app :class:`snapper.application.retention.scheduler.RetentionScheduler`.
That scheduler runs inside the FastAPI lifespan and calls the archiver
with ``purge=not RETENTION_DRY_RUN``, which defaults to false — adding
``candles`` there would start deleting market data on the first tick,
from inside the API process, on every deployment that pulled the change.
The same reasoning already blocks ``trades`` from that loop.

Every mutating command therefore defaults to dry-run and requires
``--apply``, matching :mod:`snapper.cli.daily_partitions`, whose
short-lived host engine helper this module reuses rather than duplicating
the async-to-sync URL rules.
"""

import os
import shutil
from datetime import UTC
from datetime import date
from datetime import datetime
from typing import Final
from typing import NoReturn

import typer
from sqlalchemy.engine import Connection
from sqlalchemy.engine import Engine
from sqlalchemy.exc import SQLAlchemyError

from snapper.application.retention.candle_policies import BATCH_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import DEFAULT_MAX_LEAVES_PER_RUN
from snapper.application.retention.candle_policies import DEFAULT_MAX_ROWS_PER_RUN
from snapper.application.retention.candle_policies import DEFAULT_MIN_ROOT_FREE_GIB
from snapper.application.retention.candle_policies import DEFAULT_SWEEP_BATCH_ROWS
from snapper.application.retention.candle_policies import DISABLED_ENV_VAR
from snapper.application.retention.candle_policies import MAX_LEAVES_ENV_VAR
from snapper.application.retention.candle_policies import MAX_ROWS_ENV_VAR
from snapper.application.retention.candle_policies import MIN_ROOT_FREE_GIB_ENV_VAR
from snapper.application.retention.candle_policies import CandlePlanePolicy
from snapper.application.retention.candle_policies import CandleRetentionMechanism
from snapper.application.retention.candle_policies import load_candle_policies
from snapper.application.retention.candle_policies import require_present_anchor
from snapper.application.retention.candle_policies import resolve_disabled
from snapper.application.retention.candle_policies import resolve_positive_int
from snapper.application.retention.candle_policies import retention_cutoff
from snapper.cli.daily_partitions import host_engine as _host_engine
from snapper.data.candle_retention import CandleLeafPlan
from snapper.data.candle_retention import CandleRetentionError
from snapper.data.candle_retention import CandleSweepBounds
from snapper.data.candle_retention import CandleSweepResult
from snapper.data.candle_retention import count_eligible_rows
from snapper.data.candle_retention import plan_expired_leaves
from snapper.data.candle_retention import sweep_flat_candles
from snapper.data.daily_partitions import DailyPartitionError

_DRY_RUN_FLAG: Final[str] = "--dry-run/--apply"
_ROOT_MOUNT: Final[str] = "/"
_BYTES_PER_GIB: Final[int] = 1024**3

candle_retention_app = typer.Typer(
    add_completion=False,
    no_args_is_help=True,
    help="Plan and apply plane-scoped retention for the candles table.",
)


def _today_utc(raw: str | None) -> date:
    """Resolve an optional operator override to today's UTC date.

    An override is accepted only if it is not in the future. Every cutoff
    is ``anchor - retain_days``, so a future anchor shortens every plane
    by exactly the amount it lies, and ``--today $(date -d '+1 year' +%F)``
    with ``--apply`` would sweep the whole flat corpus. Replaying against
    a PAST date stays legal: it can only ever retain more.

    Args:
        raw: ``YYYY-MM-DD`` override, or no override.

    Returns:
        The UTC date anchoring every retention cutoff.

    Raises:
        ValueError: If the override is unparseable or lies ahead of the
            real UTC clock.
    """
    if raw is None:
        return datetime.now(UTC).date()
    anchor = date.fromisoformat(raw)
    require_present_anchor(anchor)
    return anchor


def _root_free_gib() -> float | None:
    """Sample free space on the root filesystem.

    Returns:
        Free gibibytes on ``/``, or ``None`` when the mount is
        unreadable.
    """
    try:
        usage = shutil.disk_usage(_ROOT_MOUNT)
    except OSError:
        return None
    return usage.free / _BYTES_PER_GIB


def _min_root_free_gib(override: int | None) -> int:
    """Resolve the configured root free-space floor in GiB.

    The flag is validated rather than trusted. The env path already falls
    back on a non-positive value, so without this check the ONLY way to
    silence the disk alarm would be a flag typo: ``--min-free-gib 0``
    exits zero on a full disk and reads as a healthy cron line.

    Args:
        override: Explicit operator value, or no override.

    Returns:
        Positive floor in GiB.

    Raises:
        CandleRetentionError: If the explicit override is not positive.
    """
    if override is not None:
        if override <= 0:
            raise CandleRetentionError(
                f"candle retention min_free_gib must be positive, got {override}: "
                "a non-positive floor silences the root disk alarm entirely"
            )
        return override
    return resolve_positive_int(
        os.environ.get(MIN_ROOT_FREE_GIB_ENV_VAR),
        DEFAULT_MIN_ROOT_FREE_GIB,
    )


def _echo_root_free(floor_gib: int) -> bool:
    """Print root free space and whether it sits below the floor.

    Args:
        floor_gib: Configured free-space floor in GiB.

    Returns:
        ``True`` when free space is known and below the floor.
    """
    free_gib = _root_free_gib()
    if free_gib is None:
        typer.echo(f"root free: unknown (floor {floor_gib} GiB)")
        return False
    typer.echo(f"root free: {free_gib:.1f} GiB (floor {floor_gib} GiB)")
    if free_gib >= floor_gib:
        return False
    typer.echo(
        f"!! root free space {free_gib:.1f} GiB is below the {floor_gib} GiB floor",
        err=True,
    )
    return True


def _resolved_batch_rows(override: int | None) -> int:
    """Resolve the per-batch delete size.

    Args:
        override: Explicit operator value, or no override.

    Returns:
        Positive batch size.
    """
    if override is not None:
        return override
    return resolve_positive_int(os.environ.get(BATCH_ROWS_ENV_VAR), DEFAULT_SWEEP_BATCH_ROWS)


def _resolved_max_rows(override: int | None) -> int:
    """Resolve the per-run delete ceiling.

    Args:
        override: Explicit operator value, or no override.

    Returns:
        Positive per-run ceiling.
    """
    if override is not None:
        return override
    return resolve_positive_int(os.environ.get(MAX_ROWS_ENV_VAR), DEFAULT_MAX_ROWS_PER_RUN)


def _resolved_max_leaves(override: int | None) -> int:
    """Resolve the per-run leaf DETACH ceiling.

    Args:
        override: Explicit operator value, or no override.

    Returns:
        Positive per-run leaf ceiling.
    """
    if override is not None:
        return override
    return resolve_positive_int(os.environ.get(MAX_LEAVES_ENV_VAR), DEFAULT_MAX_LEAVES_PER_RUN)


def _require_enabled() -> None:
    """Refuse a mutation while the kill switch is set.

    Raises:
        CandleRetentionError: If ``CANDLE_RETENTION_DISABLED`` is truthy.
    """
    if resolve_disabled(os.environ.get(DISABLED_ENV_VAR)):
        raise CandleRetentionError(
            f"refused: {DISABLED_ENV_VAR} is set; candle retention mutations are parked"
        )


def _dispose_engine(engine: Engine | None) -> None:
    """Dispose a constructed host engine after every command outcome.

    Args:
        engine: Short-lived engine, or no engine after an early refusal.
    """
    if engine is not None:
        engine.dispose()


def _leaf_policy(policies: tuple[CandlePlanePolicy, ...]) -> CandlePlanePolicy:
    """Select the single leaf-detach plane policy.

    Args:
        policies: Validated plane policies.

    Returns:
        The real-bar policy.

    Raises:
        CandleRetentionError: If no leaf-detach policy is configured.
    """
    for policy in policies:
        if policy.mechanism is CandleRetentionMechanism.LEAF_DETACH:
            return policy
    raise CandleRetentionError("no leaf-detach candle retention policy is configured")


def _render_sweep(result: CandleSweepResult) -> None:
    """Print one flat-bar sweep outcome for an operator.

    Args:
        result: Typed sweep result.
    """
    typer.echo(f"mode: {'dry-run' if result.dry_run else 'applied'}")
    for report in result.reports:
        typer.echo(
            f"  {report.plane.value}: retain={report.retain_days}d "
            f"cutoff={report.cutoff_day.isoformat()} "
            f"eligible={report.eligible_rows} deleted={report.deleted_rows}"
        )
    typer.echo(f"budget exhausted: {'YES' if result.budget_exhausted else 'no'}")


def _render_leaf_plan(plan: CandleLeafPlan) -> None:
    """Print one real-bar leaf plan for an operator.

    Args:
        plan: Typed leaf detach plan.
    """
    typer.echo(f"mode: {'applied' if plan.applied else 'dry-run'}")
    typer.echo(f"real-bar cutoff: {plan.cutoff_day.isoformat()}")
    typer.echo(f"expired leaves: {len(plan.days)}")
    for statement in plan.statements:
        typer.echo(statement)
    if plan.truncated:
        typer.echo("truncated: YES - more expired leaves remain; run again")
    if plan.undated_partitions:
        typer.echo(
            "never expires by this command: " + ", ".join(plan.undated_partitions),
        )


def _fatal(error: Exception) -> NoReturn:
    """Convert an operator-facing refusal to a stable nonzero exit.

    Args:
        error: Validated input or retention refusal.

    Raises:
        typer.Exit: Always, with refusal exit code one.
    """
    typer.echo(str(error), err=True)
    raise typer.Exit(code=1)


@candle_retention_app.command(name="plan")
def plan_command(
    today: str | None = typer.Option(None, "--today", help="UTC anchor date as YYYY-MM-DD"),
    min_free_gib: int | None = typer.Option(
        None,
        "--min-free-gib",
        help="Root free-space floor in GiB; defaults to CANDLE_RETENTION_MIN_ROOT_FREE_GIB.",
    ),
) -> None:
    """Report every plane's cutoff and eligible row count without deleting.

    Args:
        today: Optional UTC anchor override.
        min_free_gib: Optional root free-space floor override.
    """
    engine: Engine | None = None
    try:
        policies = load_candle_policies()
        anchor_day = _today_utc(today)
        _echo_root_free(_min_root_free_gib(min_free_gib))
        typer.echo(f"anchor: {anchor_day.isoformat()}")
        engine = _host_engine()
        with engine.connect() as connection:
            for policy in policies:
                _echo_policy(connection, policy, anchor_day)
    except (
        CandleRetentionError,
        DailyPartitionError,
        SQLAlchemyError,
        ValueError,
        OSError,
    ) as error:
        _fatal(error)
    finally:
        _dispose_engine(engine)


def _echo_policy(
    connection: Connection,
    policy: CandlePlanePolicy,
    anchor_day: date,
) -> None:
    """Measure one plane against the anchor date and print its line.

    The leaf-detach plane has no row predicate, so it reports its cutoff
    without a row count rather than a misleading zero.

    Args:
        connection: Open synchronous SQLAlchemy connection.
        policy: Plane policy to measure.
        anchor_day: UTC anchor date.
    """
    cutoff_day = retention_cutoff(anchor_day, policy)
    if policy.mechanism is CandleRetentionMechanism.LEAF_DETACH:
        rows = "leaf-detach"
    else:
        rows = str(count_eligible_rows(connection, policy.plane, cutoff_day))
    typer.echo(
        f"  {policy.plane.value}: retain={policy.retain_days}d "
        f"cutoff={cutoff_day.isoformat()} eligible={rows}"
    )


@candle_retention_app.command(name="sweep")
def sweep_command(
    today: str | None = typer.Option(None, "--today", help="UTC anchor date as YYYY-MM-DD"),
    batch_rows: int | None = typer.Option(None, "--batch-rows", help="Rows per committed batch."),
    max_rows: int | None = typer.Option(None, "--max-rows", help="Hard per-run delete ceiling."),
    dry_run: bool = typer.Option(
        True,
        _DRY_RUN_FLAG,
        help="Count by default; --apply explicitly deletes rows.",
    ),
) -> None:
    """Plan or apply the bounded flat-bar sweep across both row planes.

    Args:
        today: Optional UTC anchor override.
        batch_rows: Optional per-batch size override.
        max_rows: Optional per-run ceiling override.
        dry_run: Safe default; ``--apply`` is required to delete.
    """
    engine: Engine | None = None
    try:
        if not dry_run:
            _require_enabled()
        policies = load_candle_policies()
        anchor_day = _today_utc(today)
        engine = _host_engine()
        with engine.connect() as connection:
            result = sweep_flat_candles(
                connection,
                policies,
                anchor_day,
                CandleSweepBounds(
                    batch_rows=_resolved_batch_rows(batch_rows),
                    max_rows=_resolved_max_rows(max_rows),
                ),
                dry_run=dry_run,
            )
        _render_sweep(result)
    except (CandleRetentionError, SQLAlchemyError, ValueError, OSError) as error:
        _fatal(error)
    finally:
        _dispose_engine(engine)


@candle_retention_app.command(name="detach-expired")
def detach_expired_command(
    today: str | None = typer.Option(None, "--today", help="UTC anchor date as YYYY-MM-DD"),
    max_leaves: int | None = typer.Option(
        None,
        "--max-leaves",
        help="Hard per-run leaf DETACH ceiling.",
    ),
    dry_run: bool = typer.Option(
        True,
        _DRY_RUN_FLAG,
        help="Print the plan by default; --apply explicitly executes DETACH.",
    ),
) -> None:
    """Plan or detach every ``candles`` leaf beyond the real-bar horizon.

    Args:
        today: Optional UTC anchor override.
        max_leaves: Optional per-run leaf ceiling override.
        dry_run: Safe default; ``--apply`` is required for DDL.
    """
    engine: Engine | None = None
    try:
        if not dry_run:
            _require_enabled()
        policy = _leaf_policy(load_candle_policies())
        anchor_day = _today_utc(today)
        engine = _host_engine()
        with engine.connect() as connection:
            plan = plan_expired_leaves(
                connection,
                policy,
                anchor_day,
                _resolved_max_leaves(max_leaves),
                dry_run=dry_run,
            )
        _render_leaf_plan(plan)
    except (
        CandleRetentionError,
        DailyPartitionError,
        SQLAlchemyError,
        ValueError,
        OSError,
    ) as error:
        _fatal(error)
    finally:
        _dispose_engine(engine)


@candle_retention_app.command(name="free-space")
def free_space_command(
    min_free_gib: int | None = typer.Option(
        None,
        "--min-free-gib",
        help="Root free-space floor in GiB; defaults to CANDLE_RETENTION_MIN_ROOT_FREE_GIB.",
    ),
) -> None:
    """Report root free space and exit nonzero below the configured floor.

    The archive cron's own ``MIN_FREE_GB`` guard protects the archive
    disk, never ``/``. This command is the matching root-filesystem
    check, and it exits nonzero so a cron wrapper sees the breach instead
    of a line in a monthly log nobody reads.

    Args:
        min_free_gib: Optional floor override in GiB.

    Raises:
        typer.Exit: With code one when free space is below the floor, or
            when the requested floor is itself refused.
    """
    try:
        floor_gib = _min_root_free_gib(min_free_gib)
    except CandleRetentionError as error:
        _fatal(error)
    if _echo_root_free(floor_gib):
        raise typer.Exit(code=1)
