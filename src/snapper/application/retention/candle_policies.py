"""Declarative per-plane retention policy for the ``candles`` table.

``RETENTION_POLICIES`` in :mod:`snapper.application.retention.policies`
covers append-only EVENT tables only, and ``validate_policies`` rejects
anything outside :data:`snapper.data.archiver.EVENT_TABLES`. ``candles``
is a bitemporal SCD2 table, so it cannot be expressed there and has
carried no retention rule at all.

This module supplies the missing rule, and it is deliberately
*plane-scoped* rather than table-scoped: different kinds of candle row
have very different evidential value, so a single ``retain_days`` for
the whole table would either delete evidence a currency conversion still
needs or keep two orders of magnitude more flat bars than anyone reads.

Three planes:

* :attr:`CandlePlane.FLAT_FOREX` — a minute-completion flat bar on a
  forex-class instrument. These are the bars an exact-minute FX
  conversion election can still need long after the fact, so they get
  the LONGEST flat horizon (default 120 days).
* :attr:`CandlePlane.FLAT_OTHER` — a minute-completion flat bar on any
  other asset class. This is the bulk of the volume and the cheapest to
  regenerate on read (the ``/api/candles`` façade re-derives an interior
  hole from the surrounding closes), so it gets the SHORTEST horizon
  (default 7 days).
* :attr:`CandlePlane.REAL` — every bar that is not a flat 1m bar. These
  are irreplaceable observations and are retained ~2 years, and they are
  removed by detaching an expired daily PostgreSQL leaf rather than by
  deleting rows.

The flat/real split is what makes the mechanism split necessary. A flat
bar lives inside the SAME daily leaf as the real bars of the same day,
so no partition operation can express "sweep the flats at 7 days, keep
the real bars for two years" — the flat tier has to be a bounded row
delete, and only the real tier can be a leaf detach.

Every horizon is an operator-controlled env var with a safe default;
see :data:`ENV_VARS`. Thresholds are read at CLI invocation, never
inside the FastAPI process — see
:mod:`snapper.cli.candle_retention` for why.
"""

import os
from dataclasses import dataclass
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from enum import StrEnum
from typing import Final


class CandlePlane(StrEnum):
    """One retention plane of the ``candles`` table."""

    FLAT_FOREX = "flat_forex"
    FLAT_OTHER = "flat_other"
    REAL = "real"


class CandleRetentionMechanism(StrEnum):
    """How rows of one plane leave the database."""

    ROW_DELETE = "row_delete"
    LEAF_DETACH = "leaf_detach"


@dataclass(frozen=True, slots=True)
class CandlePlanePolicy:
    """Retention rule for one candle plane.

    Attributes:
        plane: The classified plane this rule governs.
        retain_days: Whole UTC days of guaranteed residency. A row whose
            ``open_at`` is at or after ``today_utc - retain_days`` is
            never eligible.
        mechanism: How eligible rows are removed —
            :attr:`CandleRetentionMechanism.ROW_DELETE` for a bounded
            batched physical delete, or
            :attr:`CandleRetentionMechanism.LEAF_DETACH` for detaching a
            whole expired daily PostgreSQL leaf.
    """

    plane: CandlePlane
    retain_days: int
    mechanism: CandleRetentionMechanism


DEFAULT_FLAT_FOREX_RETAIN_DAYS: Final[int] = 120
"""Flat bars on forex-class instruments outlive every conversion window.

A single-instrument P&L reconstruction runs up to 91 days back and the
conversion rule is exact-minute, so the flat plane for any currency a
conversion can elect must survive longer than that reconstruction. 120
days is the plan's figure and costs roughly 17M rows.
"""

DEFAULT_FLAT_OTHER_RETAIN_DAYS: Final[int] = 7
"""Flat bars on every other asset class are the cheapest rows we hold.

They carry no volume, no trades and a carried close, and the read façade
re-derives an interior hole on demand, which is precisely what makes
deleting them affordable rather than lossy.
"""

DEFAULT_REAL_RETAIN_DAYS: Final[int] = 730
"""Real bars are irreplaceable observations: keep roughly two years."""

MAX_SWEEP_BATCH_ROWS: Final[int] = 500
"""Hard ceiling on rows bound into one batch DELETE.

The sweep deletes by explicit primary key, so the batch size IS the
statement's bind-parameter count. SQLite's ``SQLITE_MAX_VARIABLE_NUMBER``
is 999 on builds before 3.32 and 32766 after, so an unbounded batch turns
a configuration typo into an ``OperationalError`` raised AFTER earlier
batches have already committed — a half-finished run with a traceback
instead of a refusal.

500 is not a fresh guess: :meth:`snapper.data.repository.Repository`
``delete_rows_by_id`` performs the same physical delete on the same
``Candle`` model and already fixes its batch at 500 "to stay within
SQLite parameter limits". Matching it keeps one number in the codebase
rather than two that can drift apart.
"""

DEFAULT_SWEEP_BATCH_ROWS: Final[int] = MAX_SWEEP_BATCH_ROWS
"""Rows deleted per committed batch.

Small enough that a kill mid-run loses at most one batch, and small
enough that a per-row DELETE trigger (the candle evidence journal is a
live design) never has to journal one enormous transaction. It equals
:data:`MAX_SWEEP_BATCH_ROWS` deliberately: the ceiling is the largest
value that is safe on every supported backend, so shipping anything
lower as the default would only cost round trips without buying safety,
and the knob exists to lower it under load, never to raise it.
"""

DEFAULT_MAX_LEAVES_PER_RUN: Final[int] = 32
"""Hard per-run ceiling on daily leaves one DETACH pass may remove.

The row tier has ``max_rows``; without a matching bound the leaf tier's
first production run would take ``ACCESS EXCLUSIVE`` on every expired
leaf in one unbroken sequence with no maintenance window. Thirty-two
clears a month of backlog per night, so a cold start converges in a few
nights while any single run stays interruptible.
"""

DEFAULT_MAX_ROWS_PER_RUN: Final[int] = 5_000_000
"""Hard per-run ceiling on physically deleted candle rows.

Steady-state flat-bar production with minute completion enabled is
roughly 2.1-2.7M rows/day, so one nightly run clears a day with room for
catch-up while still refusing to become an unbounded delete.
"""

DEFAULT_MIN_ROOT_FREE_GIB: Final[int] = 50
"""Root-filesystem free-space floor, in GiB, below which retention warns.

The archive cron's own ``MIN_FREE_GB=50`` guard protects the archive
disk, not ``/``; this is the matching floor for the root filesystem and
is the operator's stated decision point for widening retention.
"""

FLAT_FOREX_DAYS_ENV_VAR: Final[str] = "CANDLE_RETENTION_FLAT_FOREX_DAYS"
FLAT_OTHER_DAYS_ENV_VAR: Final[str] = "CANDLE_RETENTION_FLAT_OTHER_DAYS"
REAL_DAYS_ENV_VAR: Final[str] = "CANDLE_RETENTION_REAL_DAYS"
BATCH_ROWS_ENV_VAR: Final[str] = "CANDLE_RETENTION_BATCH_ROWS"
MAX_ROWS_ENV_VAR: Final[str] = "CANDLE_RETENTION_MAX_ROWS_PER_RUN"
MAX_LEAVES_ENV_VAR: Final[str] = "CANDLE_RETENTION_MAX_LEAVES_PER_RUN"
DISABLED_ENV_VAR: Final[str] = "CANDLE_RETENTION_DISABLED"
MIN_ROOT_FREE_GIB_ENV_VAR: Final[str] = "CANDLE_RETENTION_MIN_ROOT_FREE_GIB"

_TRUTHY_ENV_VALUES: Final[frozenset[str]] = frozenset({"1", "true", "yes"})

ENV_VARS: frozenset[str] = frozenset(
    {
        FLAT_FOREX_DAYS_ENV_VAR,
        FLAT_OTHER_DAYS_ENV_VAR,
        REAL_DAYS_ENV_VAR,
        BATCH_ROWS_ENV_VAR,
        MAX_ROWS_ENV_VAR,
        MAX_LEAVES_ENV_VAR,
        DISABLED_ENV_VAR,
        MIN_ROOT_FREE_GIB_ENV_VAR,
    }
)
"""Public allowlist of env vars candle retention reads via ``os.environ``.

Consumed by :mod:`snapper.config.env_contract` to validate ``.env`` keys
against the union of every subsystem's contract.
"""


def resolve_positive_int(env_value: str | None, default: int) -> int:
    """Coerce an env var to a positive integer, falling back to a default.

    Empty, unset, unparseable and non-positive values all fall back, so a
    typo can never widen or narrow a retention horizon silently.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.
        default: Value used for every unusable input.

    Returns:
        A positive integer.
    """
    if env_value is None or env_value.strip() == "":
        return default
    try:
        value = int(env_value)
    except ValueError:
        return default
    if value <= 0:
        return default
    return value


def resolve_disabled(env_value: str | None) -> bool:
    """Parse ``CANDLE_RETENTION_DISABLED`` as a boolean kill switch.

    Truthy values: ``"1"``, ``"true"``, ``"yes"`` (case-insensitive).
    Everything else (including ``None``) is ``False``.

    Args:
        env_value: Raw env-var value, or ``None`` when unset.

    Returns:
        ``True`` iff every candle-retention mutation must refuse.
    """
    if env_value is None:
        return False
    return env_value.strip().lower() in _TRUTHY_ENV_VALUES


def build_candle_policies(
    *,
    flat_forex_days: int,
    flat_other_days: int,
    real_days: int,
) -> tuple[CandlePlanePolicy, ...]:
    """Assemble the three plane policies in execution order.

    :attr:`CandlePlane.FLAT_FOREX` comes first deliberately. It is by far
    the smaller of the two row-delete planes, so putting it ahead of the
    bulk plane means a run that exhausts its row budget still completed
    the FX plane rather than starving it every night.

    Args:
        flat_forex_days: Residency for flat bars on forex-class
            instruments.
        flat_other_days: Residency for flat bars on every other asset
            class.
        real_days: Residency for real bars, enforced by leaf detach.

    Returns:
        Validated policies ordered FX flats, other flats, real bars.

    Raises:
        ValueError: If the horizons violate the plane ordering invariant.
    """
    policies = (
        CandlePlanePolicy(
            plane=CandlePlane.FLAT_FOREX,
            retain_days=flat_forex_days,
            mechanism=CandleRetentionMechanism.ROW_DELETE,
        ),
        CandlePlanePolicy(
            plane=CandlePlane.FLAT_OTHER,
            retain_days=flat_other_days,
            mechanism=CandleRetentionMechanism.ROW_DELETE,
        ),
        CandlePlanePolicy(
            plane=CandlePlane.REAL,
            retain_days=real_days,
            mechanism=CandleRetentionMechanism.LEAF_DETACH,
        ),
    )
    validate_candle_policies(policies)
    return policies


def load_candle_policies() -> tuple[CandlePlanePolicy, ...]:
    """Build the plane policies from the process environment.

    Returns:
        Validated policies with every unset horizon at its default.

    Raises:
        ValueError: If the configured horizons violate the ordering
            invariant.
    """
    return build_candle_policies(
        flat_forex_days=resolve_positive_int(
            os.environ.get(FLAT_FOREX_DAYS_ENV_VAR),
            DEFAULT_FLAT_FOREX_RETAIN_DAYS,
        ),
        flat_other_days=resolve_positive_int(
            os.environ.get(FLAT_OTHER_DAYS_ENV_VAR),
            DEFAULT_FLAT_OTHER_RETAIN_DAYS,
        ),
        real_days=resolve_positive_int(
            os.environ.get(REAL_DAYS_ENV_VAR),
            DEFAULT_REAL_RETAIN_DAYS,
        ),
    )


def validate_candle_policies(policies: tuple[CandlePlanePolicy, ...]) -> None:
    """Raise when the configured horizons cannot hold together.

    Two orderings are load-bearing and are therefore enforced rather than
    documented:

    * ``flat_other <= flat_forex`` — the FX flat plane exists precisely
      because it must outlive the generic one. Inverting it silently
      deletes the evidence an exact-minute conversion still needs while
      keeping the bars nobody reads.
    * ``flat_forex <= real`` — flat bars must never be promised a longer
      life than the leaf that physically contains them. A leaf detach at
      the real horizon takes every row in that day, flats included, so a
      longer flat horizon would be a promise the mechanism cannot keep.

    Args:
        policies: The three plane policies to check.

    Raises:
        ValueError: If a horizon is non-positive, a plane is missing or
            duplicated, or either ordering is violated.
    """
    by_plane = {policy.plane: policy for policy in policies}
    if len(by_plane) != len(policies) or set(by_plane) != set(CandlePlane):
        raise ValueError(
            "candle retention requires exactly one policy per plane: "
            f"{', '.join(sorted(plane.value for plane in CandlePlane))}"
        )
    for policy in policies:
        if policy.retain_days <= 0:
            raise ValueError(
                f"candle retention horizon for plane {policy.plane.value!r} "
                f"must be a positive number of days, got {policy.retain_days}"
            )
    flat_forex = by_plane[CandlePlane.FLAT_FOREX].retain_days
    flat_other = by_plane[CandlePlane.FLAT_OTHER].retain_days
    real = by_plane[CandlePlane.REAL].retain_days
    if flat_other > flat_forex:
        raise ValueError(
            f"candle retention refuses flat_other={flat_other}d above "
            f"flat_forex={flat_forex}d: the forex flat plane exists to outlive "
            "the generic one, so inverting them deletes conversion evidence "
            "while keeping the bars nothing reads"
        )
    if flat_forex > real:
        raise ValueError(
            f"candle retention refuses flat_forex={flat_forex}d above "
            f"real={real}d: a daily leaf detach at the real horizon removes "
            "every row of that day including its flat bars, so a longer flat "
            "horizon is a promise the mechanism cannot keep"
        )


def retention_cutoff(today_utc: date, policy: CandlePlanePolicy) -> date:
    """Map one policy to its exclusive eligibility boundary.

    A candle is eligible when its ``open_at`` falls strictly before UTC
    midnight of the returned day, which retains the full window
    ``[today_utc - retain_days, today_utc]``. This is the same cutoff
    rule :func:`snapper.data.daily_partitions.detach` applies to a daily
    leaf, so the row tier and the leaf tier can never disagree about
    which day is expired.

    Args:
        today_utc: UTC date anchoring the window.
        policy: Plane policy supplying ``retain_days``.

    Returns:
        The first retained UTC day; everything strictly older is
        eligible.
    """
    return today_utc - timedelta(days=policy.retain_days)


def require_present_anchor(today_utc: date) -> None:
    """Refuse an anchor date that has not happened yet.

    Every cutoff in this subsystem is ``anchor - retain_days``, so an
    anchor in the future moves every horizon toward the present by
    exactly the amount it lies. ``--today $(date -d '+1 year' +%F)`` in a
    cron line is one keystroke away from ``--today $(date +%F)`` and,
    combined with ``--apply``, would sweep the entire flat corpus
    including bars written minutes earlier.

    The leaf tier is separately protected: it hands the lifecycle module
    the real UTC anchor, so that module's own thirty-day ``candles``
    horizon still refuses. That barrier caps the damage at thirty days,
    not at the configured 730, and the row tier has no equivalent second
    barrier at all — which is why the anchor itself is validated here,
    once, for both tiers.

    A past anchor stays legal: replaying an interrupted run against
    yesterday's date is a normal operator act and can only ever retain
    MORE than the honest clock would.

    Args:
        today_utc: Candidate UTC anchor date.

    Raises:
        ValueError: If the anchor is later than the current UTC date.
    """
    today = datetime.now(UTC).date()
    if today_utc > today:
        raise ValueError(
            f"candle retention refuses the future anchor {today_utc.isoformat()}: "
            f"today is {today.isoformat()} UTC, and an anchor ahead of the clock "
            "shortens every plane's horizon by exactly the amount it lies"
        )
