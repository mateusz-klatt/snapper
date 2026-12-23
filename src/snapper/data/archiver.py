"""Data archivers for candle cache projection and append-only event tables.

CandleCacheArchiver exports active candle data to polygon-compatible CSV,
organized by exchange and archive_symbol.

EventArchiver exports append-only event rows (Tick, Trade, Signal,
Execution, Telemetry, Control) to per-day CSV files with full temporal
metadata, supporting merge/dedup and optional purge.

Candle cache structure:
    ``data/{exchange}/cache/{timespan}/{archive_symbol}/{year}/{date}.csv``

Event archive structure:
    ``data/archive/{table}/{exchange}/{archive_symbol}/{year}/{date}.csv``
    ``data/archive/{table}/{year}/{date}.csv``  (flat tables)
"""

import csv
import errno
import json
import os
from collections import defaultdict
from collections.abc import Callable
from collections.abc import Iterable
from collections.abc import Iterator
from collections.abc import Sequence
from compression import zstd
from dataclasses import dataclass
from dataclasses import field
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from decimal import Decimal
from itertools import batched
from itertools import chain
from pathlib import Path
from shutil import copymode
from tempfile import TemporaryDirectory
from typing import Any
from typing import TextIO

from sqlalchemy import JSON
from sqlalchemy import Boolean
from sqlalchemy import DateTime
from sqlalchemy import Float
from sqlalchemy import Integer
from sqlalchemy import String
from sqlalchemy import cast
from sqlalchemy import delete
from sqlalchemy import exists
from sqlalchemy import func
from sqlalchemy import select
from sqlalchemy.types import TypeDecorator

from snapper.core.json_types import JsonValue
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import ContinuousContractConfig
from snapper.data.models import Control
from snapper.data.models import Execution
from snapper.data.models import Instrument
from snapper.data.models import InstrumentSpec
from snapper.data.models import InstrumentUnderlyingMapping
from snapper.data.models import LiveLossAnchor
from snapper.data.models import LiveLossFunding
from snapper.data.models import LiveLossOutage
from snapper.data.models import LiveLossSample
from snapper.data.models import MarketSnapshot
from snapper.data.models import Order
from snapper.data.models import Position
from snapper.data.models import ProcessRun
from snapper.data.models import Setting
from snapper.data.models import Signal
from snapper.data.models import Symbol
from snapper.data.models import SymbolAlias
from snapper.data.models import SymbolExchangeCapability
from snapper.data.models import Telemetry
from snapper.data.models import Tick
from snapper.data.models import Trade
from snapper.data.models import TradeCommand
from snapper.data.models import UnderlyingAsset
from snapper.data.models import User
from snapper.data.models import UserLoginEvent
from snapper.data.repository import DatabaseRepository
from snapper.data.repository_types import CandleArchiveKey
from snapper.data.repository_types import CandleArchiveRow

_HEADER = [
    "timestamp",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "transactions",
]


def _format_decimal(value: float | None) -> str:
    """Format a float value for CSV output with full decimal precision.

    Uses Decimal internally to avoid scientific notation and trailing
    zeros, matching Polygon loader CSV output exactly.

    Args:
        value: Float value to format, or None.

    Returns:
        String representation suitable for CSV.
    """
    if value is None:
        return "0"
    s = format(Decimal(str(value)), "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return s


@dataclass(slots=True)
class ExportResult:
    """Result of an archive export operation.

    Attributes:
        files_written: Number of CSV files written.
        rows_exported: Total number of rows exported.
        rows_purged: Number of rows deleted from DB (0 unless purge requested).
    """

    files_written: int
    rows_exported: int
    rows_purged: int = 0


def _candle_row_to_csv_tuple(
    row: tuple[datetime, float, float, float, float, float, float | None, int | None],
) -> tuple[str, ...]:
    """Convert a candle DB row to CSV-ready string tuple.

    Args:
        row: ``(open_at, open, high, low, close, volume, vwap, trades)``.

    Returns:
        Tuple of formatted strings matching ``_HEADER`` column order.
    """
    open_at, o, h, low, c, vol, vwap, trades = row
    return (
        open_at.isoformat(),
        _format_decimal(o),
        _format_decimal(h),
        _format_decimal(low),
        _format_decimal(c),
        _format_decimal(vol),
        _format_decimal(vwap),
        str(trades or 0),
    )


def _read_existing_csv_with_header(
    path: Path,
) -> tuple[list[str] | None, list[tuple[str, ...]]]:
    """Read an existing CSV file, returning its header and data rows.

    Args:
        path: Path to existing CSV file.

    Returns:
        Tuple of (header column names or None, data-row string tuples).
    """
    if not path.exists():
        return None, []
    with path.open(encoding="utf-8", newline="") as f:
        reader = csv.reader(f)
        header = next(reader, None)
        if header is None:
            return None, []
        return list(header), [tuple(row) for row in reader]


def _read_existing_csv(path: Path) -> list[tuple[str, ...]]:
    """Read existing CSV file and return data rows as string tuples.

    Args:
        path: Path to existing CSV file.

    Returns:
        List of string tuples (excluding header row).
    """
    return _read_existing_csv_with_header(path)[1]


def _normalize_rows_to_columns(
    header: list[str] | None,
    rows: list[tuple[str, ...]],
    columns: Sequence[str],
) -> list[tuple[str, ...]]:
    """Remap rows exported under an old header onto the current columns.

    Schema-evolution guard: a state-table or event-table export merges
    pre-existing archive rows with fresh DB rows and rewrites the file
    under the CURRENT model header. When the model gained columns since
    the file was written (e.g. the positions provenance columns, or the
    executions scope/counter columns), old-width tuples merged verbatim
    would misalign against the wider header and break restore with an
    index error. Rows are remapped by column
    NAME; columns the old schema lacked are padded with empty strings,
    which every CSV value parser restores as NULL.

    Args:
        header: Header the existing rows were written under (None when
            the file was absent or empty).
        rows: Existing data rows read from the file.
        columns: Current model archive column order.

    Returns:
        Rows aligned to the current column order. Rows whose temporal
        identity (public_id, timestamp, known_to — the first three
        archive columns) cannot be recovered are dropped: they are
        unrestorable and would crash the merge dedup or a later
        restore.
    """
    if header is None:
        return rows
    width = len(columns)
    same_header = header == list(columns)
    index_by_name = {name: index for index, name in enumerate(header)}
    normalized: list[tuple[str, ...]] = []
    for row in rows:
        if same_header and len(row) == width:
            normalized.append(row)
            continue
        normalized.append(
            tuple(
                (
                    row[index_by_name[name]]
                    if name in index_by_name and index_by_name[name] < len(row)
                    else ""
                )
                for name in columns
            )
        )
    return [row for row in normalized if row[0] and row[1] and row[2]]


def _merge_and_dedup(
    existing: list[tuple[str, ...]],
    new_rows: list[tuple[str, ...]],
) -> list[tuple[str, ...]]:
    """Merge new rows into existing, dedup by full row content, sort by timestamp.

    Args:
        existing: Rows already in CSV file.
        new_rows: New rows from DB export.

    Returns:
        Deduplicated, sorted rows.
    """
    seen: set[tuple[str, ...]] = set()
    merged: list[tuple[str, ...]] = []
    for row in [*existing, *new_rows]:
        if row not in seen:
            seen.add(row)
            merged.append(row)
    merged.sort(key=lambda r: r[0])
    return merged


def _write_candle_csv(path: Path, rows: list[tuple[str, ...]]) -> None:
    """Write candle rows to CSV file in polygon-compatible format.

    Creates parent directories as needed.

    Args:
        path: Target file path.
        rows: Pre-formatted string tuples to write.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        writer.writerow(_HEADER)
        writer.writerows(rows)


def _resolve_cache_path(
    base_dir: Path,
    exchange: str,
    timespan: str,
    archive_symbol: str,
    day: date,
) -> Path:
    """Resolve CSV path for candle cache export.

    Matches the layout used by Polygon loader for round-trip
    compatibility. Daily timespan uses monthly files.

    Args:
        base_dir: Base data directory (e.g. ``Path("data")``).
        exchange: Exchange name (e.g. ``polygon``, ``kraken``).
        timespan: Candle timespan label.
        archive_symbol: Stable archive symbol directory name.
        day: Date for the file.

    Returns:
        Path to the CSV file.
    """
    year_dir = base_dir / exchange / "cache" / timespan / archive_symbol / str(day.year)
    if timespan == "day":
        return year_dir / f"{day.year}-{day.month:02d}.csv"
    return year_dir / f"{day.isoformat()}.csv"


_TIMEFRAME_TO_TIMESPAN = {
    "1m": "minute",
    "5m": "minute",
    "15m": "minute",
    "1h": "hour",
    "1d": "day",
}


def _timeframe_to_timespan(timeframe: str) -> str:
    """Convert short timeframe label to Polygon timespan directory name.

    Args:
        timeframe: Short label (e.g. ``1m``, ``1h``, ``1d``).

    Returns:
        Timespan string.
    """
    return _TIMEFRAME_TO_TIMESPAN.get(timeframe, "minute")


class CandleCacheArchiver:
    """Export active candle data to polygon-compatible CSV cache files.

    Produces one CSV per day (or per month for daily timespan), with
    merge/dedup against existing files on disk.  Uses sync DB access
    via DatabaseRepository (maintenance/CLI operation).

    Attributes:
        _repo: Sync database repository.
        _base_dir: Base data directory for cache output.
    """

    def __init__(self, repo: DatabaseRepository, base_dir: Path) -> None:
        """Initialize the candle cache archiver.

        Args:
            repo: Sync database repository.
            base_dir: Base data directory (e.g. ``Path("data")``).
        """
        self._repo = repo
        self._base_dir = base_dir

    def export(
        self,
        *,
        exchange: str | None = None,
        archive_symbol: str | None = None,
        timeframe: str = "1m",
        day_start: date,
        day_end: date,
        dry_run: bool = False,
    ) -> ExportResult:
        """Export candle cache projection for a date range.

        Iterates over all matching instruments and exports active
        candle versions grouped by day to polygon-compatible CSV.

        Args:
            exchange: Filter by exchange (optional, exports all if None).
            archive_symbol: Filter by archive_symbol (optional).
            timeframe: Candle timeframe to export (default ``1m``).
            day_start: First day of export range (inclusive).
            day_end: Last day of export range (inclusive).
            dry_run: If True, count rows without writing files.

        Returns:
            ExportResult with file and row counts.
        """
        inst_map = self._repo.get_instrument_archive_map()
        timespan = _timeframe_to_timespan(timeframe)
        files_written = 0
        rows_exported = 0
        for inst_pub_id, (arch_sym, exch) in sorted(inst_map.items()):
            if exchange is not None and exch != exchange:
                continue
            if archive_symbol is not None and arch_sym != archive_symbol:
                continue
            result = self._export_instrument(
                inst_pub_id,
                arch_sym,
                exch,
                timeframe,
                timespan,
                day_start,
                day_end,
                dry_run,
            )
            files_written += result.files_written
            rows_exported += result.rows_exported
        return ExportResult(files_written=files_written, rows_exported=rows_exported)

    def _export_instrument(
        self,
        instrument_public_id: str,
        archive_symbol: str,
        exchange: str,
        timeframe: str,
        timespan: str,
        day_start: date,
        day_end: date,
        dry_run: bool,
    ) -> ExportResult:
        """Export candles for a single instrument over a date range.

        Args:
            instrument_public_id: Instrument to export.
            archive_symbol: Stable archive symbol for path.
            exchange: Exchange name for path.
            timeframe: Candle timeframe.
            timespan: Polygon timespan directory name.
            day_start: First day (inclusive).
            day_end: Last day (inclusive).
            dry_run: Count only, do not write.

        Returns:
            ExportResult for this instrument.
        """
        db_rows = self._repo.get_candles_for_cache_export(
            instrument_public_id,
            timeframe,
            day_start,
            day_end,
        )
        if not db_rows:
            return ExportResult(files_written=0, rows_exported=0)
        csv_tuples = [_candle_row_to_csv_tuple(r) for r in db_rows]
        if timespan == "day":
            return self._write_monthly_files(
                csv_tuples,
                exchange,
                timespan,
                archive_symbol,
                dry_run,
            )
        return self._write_daily_files(
            csv_tuples,
            exchange,
            timespan,
            archive_symbol,
            dry_run,
        )

    def _write_daily_files(
        self,
        csv_tuples: list[tuple[str, ...]],
        exchange: str,
        timespan: str,
        archive_symbol: str,
        dry_run: bool,
    ) -> ExportResult:
        """Group candle rows by day and write per-day CSV files.

        Args:
            csv_tuples: Formatted CSV rows.
            exchange: Exchange name.
            timespan: Timespan directory name.
            archive_symbol: Archive symbol directory name.
            dry_run: Count only.

        Returns:
            ExportResult with counts.
        """
        by_day: dict[date, list[tuple[str, ...]]] = defaultdict(list)
        for row in csv_tuples:
            day = datetime.fromisoformat(row[0]).date()
            by_day[day].append(row)
        files_written = 0
        rows_exported = 0
        for day in sorted(by_day):
            path = _resolve_cache_path(
                self._base_dir,
                exchange,
                timespan,
                archive_symbol,
                day,
            )
            new_rows = by_day[day]
            if dry_run:
                rows_exported += len(new_rows)
                files_written += 1
                continue
            existing = _read_existing_csv(path)
            merged = _merge_and_dedup(existing, new_rows)
            _write_candle_csv(path, merged)
            rows_exported += len(new_rows)
            files_written += 1
        return ExportResult(files_written=files_written, rows_exported=rows_exported)

    def _write_monthly_files(
        self,
        csv_tuples: list[tuple[str, ...]],
        exchange: str,
        timespan: str,
        archive_symbol: str,
        dry_run: bool,
    ) -> ExportResult:
        """Group candle rows by month and write per-month CSV files.

        Used for daily timespan to match Polygon layout.

        Args:
            csv_tuples: Formatted CSV rows.
            exchange: Exchange name.
            timespan: Timespan directory name.
            archive_symbol: Archive symbol directory name.
            dry_run: Count only.

        Returns:
            ExportResult with counts.
        """
        by_month: dict[str, list[tuple[str, ...]]] = defaultdict(list)
        for row in csv_tuples:
            dt = datetime.fromisoformat(row[0])
            key = f"{dt.year}-{dt.month:02d}"
            by_month[key].append(row)
        files_written = 0
        rows_exported = 0
        for month_key in sorted(by_month):
            year, month = month_key.split("-")
            representative_day = date(int(year), int(month), 1)
            path = _resolve_cache_path(
                self._base_dir,
                exchange,
                timespan,
                archive_symbol,
                representative_day,
            )
            new_rows = by_month[month_key]
            if dry_run:
                rows_exported += len(new_rows)
                files_written += 1
                continue
            existing = _read_existing_csv(path)
            merged = _merge_and_dedup(existing, new_rows)
            _write_candle_csv(path, merged)
            rows_exported += len(new_rows)
            files_written += 1
        return ExportResult(files_written=files_written, rows_exported=rows_exported)


_TEMPORAL_COLUMNS = ("public_id", "timestamp", "known_to", "session_id", "sequence_id")


@dataclass(frozen=True, slots=True)
class EventTableSpec:
    """Configuration for an append-only event table archive.

    Attributes:
        model: SQLAlchemy model class.
        columns: Column names to export (temporal + domain), in CSV order.
        group_column: Column used for path partitioning
            (``instrument_public_id``, ``order_public_id``, or None for
            flat tables like Telemetry/Control).
    """

    model: type[Any]
    columns: tuple[str, ...]
    group_column: str | None


EVENT_TABLES: dict[str, EventTableSpec] = {
    "ticks": EventTableSpec(
        model=Tick,
        columns=(
            *_TEMPORAL_COLUMNS,
            "instrument_public_id",
            "bid",
            "ask",
            "last",
            "volume",
        ),
        group_column="instrument_public_id",
    ),
    "trades": EventTableSpec(
        model=Trade,
        columns=(
            *_TEMPORAL_COLUMNS,
            "instrument_public_id",
            "price",
            "size",
            "side",
            "trade_id",
            "executed_at",
        ),
        group_column="instrument_public_id",
    ),
    "signals": EventTableSpec(
        model=Signal,
        columns=(
            *_TEMPORAL_COLUMNS,
            "instrument_public_id",
            "fired_at",
            "side",
            "strength",
            "reason",
            "strategy_name",
            "price",
        ),
        group_column="instrument_public_id",
    ),
    "executions": EventTableSpec(
        model=Execution,
        columns=(
            *_TEMPORAL_COLUMNS,
            "order_public_id",
            "exec_id",
            "trade_id",
            "side",
            "status",
            "price",
            "size",
            "fee",
            "fee_asset",
            "executed_at",
            "wallet_public_id",
            "exchange",
            "mode",
            "scope_sequence",
        ),
        group_column="order_public_id",
    ),
    "telemetry": EventTableSpec(
        model=Telemetry,
        columns=(
            *_TEMPORAL_COLUMNS,
            "transport",
            "direction",
            "message_type",
            "payload",
        ),
        group_column=None,
    ),
    "live_loss_samples": EventTableSpec(
        model=LiveLossSample,
        columns=(
            *_TEMPORAL_COLUMNS,
            "wallet_id",
            "account_id",
            "requested_at",
            "valid",
            "invalid_reason",
            "kraken_eur",
            "own_eur",
            "equity_eur",
            "loss_eur",
            "breach",
            "exposure",
            "anchor_id",
            "ledger_through",
            "evidence",
        ),
        group_column=None,
    ),
    "control": EventTableSpec(
        model=Control,
        columns=(
            *_TEMPORAL_COLUMNS,
            "transport",
            "direction",
            "message_type",
            "outcome",
            "detail",
            "payload",
            "client_session_id",
            "client_public_id",
        ),
        group_column=None,
    ),
}


def _format_value(value: datetime | float | int | str | dict[str, Any] | list[Any] | None) -> str:
    """Format a value for archive CSV output.

    Args:
        value: Column value from DB row.

    Returns:
        String representation: ISO format for datetime, full-precision
        decimal for float, compact JSON for dict/list, empty string
        for None.
    """
    if value is None:
        return ""
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, float):
        return _format_decimal(value)
    if isinstance(value, (dict, list)):
        return json.dumps(value, separators=(",", ":"))
    return str(value)


def _merge_and_dedup_events(
    existing: list[tuple[str, ...]],
    new_rows: list[tuple[str, ...]],
) -> list[tuple[str, ...]]:
    """Merge event rows, dedup by (public_id, timestamp, known_to).

    New rows take priority over existing on key collision (e.g. re-export
    of the same event).

    Args:
        existing: Rows already in CSV file.
        new_rows: New rows from DB export.

    Returns:
        Deduplicated rows sorted by timestamp.
    """
    seen: dict[tuple[str, str, str], tuple[str, ...]] = {}
    for row in existing:
        key = (row[0], row[1], row[2])
        seen[key] = row
    for row in new_rows:
        key = (row[0], row[1], row[2])
        seen[key] = row
    return sorted(seen.values(), key=lambda r: r[1])


def _directory_fsync_supported() -> bool:
    """Report whether this platform can open a directory and fsync its descriptor.

    POSIX opens a directory read-only and syncs it so newly created directory
    entries and atomic replacements are durable. Windows exposes no
    directory-fsync primitive and refuses ``os.open`` on directories with
    ``PermissionError``, so on ``os.name == "nt"`` crash durability stops at
    the flushed and fsynced staged CSV file.
    """
    return os.name != "nt"


def _fsync_directory(path: Path) -> None:
    """Make directory entry updates durable when the platform supports dir fsync.

    On POSIX, opens ``path`` read-only and calls ``os.fsync``. On Windows
    (``os.name == "nt"``), returns without touching the directory because
    directory descriptors cannot be opened; durability there ends at the synced
    file itself.
    """
    if not _directory_fsync_supported():
        return
    descriptor = os.open(path, os.O_RDONLY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def _fsync_directory_tree(target_dir: Path, base_dir: Path) -> None:
    """Fsync ``target_dir`` and each ancestor up to and including ``base_dir.parent``.

    Both paths are resolved first, which matches what
    :func:`_validate_archive_destination` checked, so the walk terminates by
    construction. Purge requires ``base_dir`` to exist before the export starts
    (see :meth:`CandleAuditArchiver.export`), so every directory a purging
    export creates lies inside ``base_dir``, and this fixed chain makes each
    new entry durable on every retry as well. When directory fsync is
    unsupported (Windows ``os.name == "nt"``), returns without walking, so
    crash durability there stops at the flushed and fsynced staged CSV file.

    Args:
        target_dir: Immediate parent directory of the published CSV file.
        base_dir: Configured archiver base directory.
    """
    if not _directory_fsync_supported():
        return
    resolved_target = target_dir.resolve()
    steps = len(resolved_target.relative_to(base_dir.resolve()).parts) + 2
    current = resolved_target
    for _ in range(steps):
        _fsync_directory(current)
        current = current.parent


_UNSYNCABLE_DIRECTORY_ERRNOS = frozenset({errno.EROFS, errno.EINVAL})


def _fsync_base_ancestors(base_dir: Path) -> None:
    """Make the archive base durable in every ancestor directory before a purge.

    A non-purging export may have created ``base_dir`` several levels deep
    without syncing the directories that hold those new entries, and a later
    purge would otherwise see an existing base and stop its per-file chain at
    ``base_dir.parent``. Syncing every ancestor of the resolved base, up to the
    filesystem root, closes that gap for first runs and retries alike at a
    cost bounded by the path depth. Ancestors above ``base_dir.parent`` may sit
    on read-only or special filesystems that refuse a directory fsync. Only
    ``EROFS`` and ``EINVAL`` are tolerated there, because a read-only or
    sync-incapable directory cannot have gained a new entry; any other error,
    including a permission refusal, and any error at ``base_dir`` or
    ``base_dir.parent``, propagates and blocks the purge. On Windows
    (``os.name == "nt"``) this is a no-op, like every directory fsync here.

    Args:
        base_dir: Configured archiver base directory, which must exist.
    """
    if not _directory_fsync_supported():
        return
    resolved_base = base_dir.resolve()
    strict = (resolved_base, resolved_base.parent)
    for directory in (resolved_base, *resolved_base.parents):
        try:
            _fsync_directory(directory)
        except OSError as exc:
            if directory in strict or exc.errno not in _UNSYNCABLE_DIRECTORY_ERRNOS:
                raise


def _validate_archive_destination(path: Path, base_dir: Path) -> None:
    """Ensure ``path`` resolves safely inside ``base_dir`` and is not a symlink.

    Checks before creating directories or reading/writing existing files that
    ``path.parent.resolve()`` stays within ``base_dir.resolve()``, that
    ``path.resolve()`` is strictly inside ``base_dir.resolve()`` (not equal to
    it), and that the target leaf ``path`` is not a symlink.

    Args:
        path: Candidate CSV destination path.
        base_dir: Configured archiver base directory.

    Raises:
        ValueError: When the destination is a symlink or escapes ``base_dir``.
    """
    resolved_base = base_dir.resolve()
    resolved_parent = path.parent.resolve()
    resolved_target = path.resolve()
    if (
        path.is_symlink()
        or not resolved_parent.is_relative_to(resolved_base)
        or not resolved_target.is_relative_to(resolved_base)
        or resolved_target == resolved_base
    ):
        raise ValueError(f"Archive destination {path} escapes archiver base {resolved_base}")


def _write_event_csv(
    path: Path,
    header: tuple[str, ...],
    rows: list[tuple[str, ...]],
    *,
    fsync: bool = False,
) -> None:
    """Write event rows to CSV file with header.

    Creates parent directories as needed. When ``fsync`` is True, flushes
    and syncs the file descriptor before closing so staged writes are durable
    before atomic replacement.

    Args:
        path: Target file path.
        header: Column names for the header row.
        rows: Pre-formatted string tuples to write.
        fsync: Whether to flush and ``os.fsync`` the file descriptor.
    """
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("w", encoding="utf-8", newline="") as handle:
        writer = csv.writer(handle, lineterminator="\n", quoting=csv.QUOTE_MINIMAL)
        writer.writerow(header)
        writer.writerows(rows)
        if fsync:
            handle.flush()
            os.fsync(handle.fileno())


def _read_candle_audit_csv(path: Path) -> list[tuple[str, ...]]:
    """Read archived candle versions in the current columns.

    The export rewrites this file and then deletes the versions from the database.
    So a file that it can't read completely stops the export.

    Args:
        path: File of one day, which may not exist yet.

    Returns:
        The rows. Those of an older file have empty fields for the missing columns.

    Raises:
        ValueError: If the header is unknown or a row has a wrong number of fields.
    """
    header, rows = _read_existing_csv_with_header(path)
    if header is None:
        return []
    if tuple(header) not in (_CANDLE_AUDIT_COLUMNS, _SOURCELESS_CANDLE_AUDIT_COLUMNS):
        raise ValueError(f"Unknown header in the candle archive {path}: {header}")
    if any(len(row) != len(header) for row in rows):
        raise ValueError(f"Incomplete row in the candle archive {path}")
    unknown = ("",) * (len(_CANDLE_AUDIT_COLUMNS) - len(header))
    return [(*row, *unknown) for row in rows]


def _publish_candle_audit_csv(path: Path, rows: list[tuple[str, ...]], base_dir: Path) -> None:
    """Validate destination, stage, fsync, replace, and sync directory chain.

    Verifies via :func:`_validate_archive_destination` that ``path`` resolves
    inside ``base_dir`` and is not a symlink before any ``mkdir`` or write.
    Stages, flushes, and fsyncs the temporary CSV before atomic replacement,
    then calls :func:`_fsync_directory_tree` to sync ``path.parent`` through
    ``base_dir.parent`` on POSIX (no-op on Windows).
    """
    _validate_archive_destination(path, base_dir)
    path.parent.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory(dir=path.parent, prefix=".ca-") as staging_dir:
        staged_csv = Path(staging_dir) / "archive.tmp"
        _write_event_csv(staged_csv, _CANDLE_AUDIT_COLUMNS, rows, fsync=True)
        if path.is_file():
            copymode(path, staged_csv)
        staged_csv.replace(path)
    _fsync_directory_tree(path.parent, base_dir)


def _resolve_event_path(
    base_dir: Path,
    table_name: str,
    day: date,
    exchange: str | None = None,
    archive_symbol: str | None = None,
) -> Path:
    """Resolve CSV path for event archive export.

    Instrument/order-bound tables include exchange and archive_symbol
    in the path.  Flat tables (telemetry, control) use a simpler layout.

    Args:
        base_dir: Base data directory (e.g. ``Path("data")``).
        table_name: Table name (e.g. ``ticks``, ``telemetry``).
        day: Date for the file.
        exchange: Exchange name (for partitioned tables).
        archive_symbol: Archive symbol (for partitioned tables).

    Returns:
        Path to the CSV file.
    """
    parts = base_dir / "archive" / table_name
    if exchange is not None and archive_symbol is not None:
        parts = parts / exchange / archive_symbol
    return parts / str(day.year) / f"{day.isoformat()}.csv"


class ExecutionPurgeUnsupportedError(RuntimeError):
    """Raised when an archive export requests a purge of the executions ledger.

    Executions are the replayable evidence behind the spot
    reconciliation counted range proof
    (``count(rows in (anchor_seq, W]) == W - anchor_seq``). Deciding
    which execution rows are safe to delete requires reading the active
    anchor watermarks and each scope's ``max(scope_sequence)`` tip, and
    then deleting under that decision. The archiver is a synchronous,
    separate-process consumer whose reads and deletes are independent
    transactions; nothing serializes them against the anchor writer,
    which commits through a different engine and event loop. An anchor
    committing between the protection read and the delete would strand
    rows above a live watermark, failing the counted proof closed
    forever for that account — and the anchor is immutable, so the
    supported API cannot repair it.

    A filtered purge is therefore only as sound as a lock that does not
    exist. Rather than present a probabilistic guard as a guarantee,
    execution purge fails closed here. This mirrors
    :class:`ExecutionRestoreUnsupportedError`: both refuse an operation
    that cannot be proven safe against the scope counter protocol.
    Executions are still fully exported to CSV; only the DB delete is
    refused. Lifting this refusal requires a cross-process lock shared
    from anchor capture through anchor commit and by the
    protection-plus-delete path, designed against the counted proof once
    it exists.
    """


class EventArchiver:
    """Export append-only event rows to per-day CSV archive files.

    Handles three table categories:

    - **Instrument-bound** (Tick, Trade, Signal): partitioned by
      exchange and archive_symbol via ``instrument_public_id``.
    - **Order-bound** (Execution): partitioned by exchange and
      archive_symbol via ``order_public_id`` -> Order -> Instrument.
    - **Flat** (Telemetry, Control, LiveLossSample): no instrument partitioning.

    CSV files contain full temporal metadata (``public_id``, ``timestamp``,
    ``known_to``, ``session_id``, ``sequence_id``) plus all domain columns.
    Merge/dedup with existing files uses ``(public_id, timestamp, known_to)``
    as the dedup key.

    Execution purge is refused outright
    (:class:`ExecutionPurgeUnsupportedError`); executions export to CSV
    but are never deleted from the DB.

    Attributes:
        _repo: Sync database repository.
        _base_dir: Base data directory for archive output.
    """

    def __init__(self, repo: DatabaseRepository, base_dir: Path) -> None:
        """Initialize the event archiver.

        Args:
            repo: Sync database repository.
            base_dir: Base data directory (e.g. ``Path("data")``).
        """
        self._repo = repo
        self._base_dir = base_dir

    def export(
        self,
        *,
        table: str,
        exchange: str | None = None,
        archive_symbol: str | None = None,
        day_start: date,
        day_end: date,
        dry_run: bool = False,
        purge: bool = False,
    ) -> ExportResult:
        """Export event rows for a date range to CSV.

        Queries all rows whose ``timestamp`` falls within
        ``[day_start, day_end]``, groups them by day (and optionally
        by exchange/archive_symbol), and writes per-day CSV files with
        merge/dedup against existing files on disk.

        Args:
            table: Event table name (``ticks``, ``trades``, ``signals``,
                ``executions``, ``telemetry``, ``control``,
                ``live_loss_samples``).
            exchange: Filter by exchange (instrument/order-bound only).
            archive_symbol: Filter by archive_symbol.
            day_start: First day (inclusive) of timestamp range.
            day_end: Last day (inclusive) of timestamp range.
            dry_run: If True, count rows without writing files.
            purge: If True, delete exported rows from DB after writing.
                Refused for ``executions`` — see
                :class:`ExecutionPurgeUnsupportedError`.

        Returns:
            ExportResult with file, row, and purge counts.

        Raises:
            ValueError: If table name is not a valid event table.
            ExecutionPurgeUnsupportedError: If ``purge`` is requested for
                ``executions``. Raised before any file is written or any
                row is read, so an unsupported request has no side
                effects. ``dry_run`` does not exempt the request: a plan
                that can never be executed must not be reported as one.
        """
        spec = EVENT_TABLES.get(table)
        if spec is None:
            raise ValueError(f"Unknown event table: {table}")
        if purge and spec.model is Execution:
            raise ExecutionPurgeUnsupportedError(
                "execution archive purge is refused: choosing purgeable rows "
                "requires reading active anchor watermarks and per-scope "
                "sequence tips, but the archiver's reads and delete are "
                "separate transactions that nothing serializes against the "
                "anchor writer; an anchor committing mid-purge would strand "
                "rows above a live watermark and fail the counted range proof "
                "closed forever. Export executions without --purge"
            )

        rows = self._repo.get_event_rows_for_archive(
            spec.model,
            spec.columns,
            day_start,
            day_end,
        )
        if not rows:
            return ExportResult(files_written=0, rows_exported=0, rows_purged=0)

        files, row_ids = self._group_rows(
            spec,
            table,
            rows,
            exchange,
            archive_symbol,
        )

        if dry_run:
            return ExportResult(
                files_written=len(files),
                rows_exported=len(row_ids),
                rows_purged=0,
            )

        files_written = 0
        for path in sorted(files):
            existing_header, existing_rows = _read_existing_csv_with_header(path)
            existing = _normalize_rows_to_columns(existing_header, existing_rows, spec.columns)
            merged = _merge_and_dedup_events(existing, files[path])
            _write_event_csv(path, spec.columns, merged)
            files_written += 1

        rows_purged = 0
        if purge and row_ids:
            rows_purged = self._purge_events(spec, row_ids)

        return ExportResult(
            files_written=files_written,
            rows_exported=len(row_ids),
            rows_purged=rows_purged,
        )

    def _purge_events(self, spec: EventTableSpec, row_ids: list[int]) -> int:
        """Protect live ownership signals and live loss references during purge.

        Signals cited by live strategy trade commands prove strategy inventory
        ownership across multi-week holds and must not be purged. For live
        loss samples, a new anchor can only cite a fresh sample, the watch can
        only cite the latest valid one or an anchor, the latest identified
        account prevents reactivating a moved account, and every reference a
        funding entry was detected against must survive.
        """
        if spec.model is Signal:
            return self._purge_unreferenced_signals(row_ids)
        if spec.model is not LiveLossSample:
            return self._repo.delete_rows_by_id(spec.model, row_ids)
        sample = LiveLossSample
        latest = (
            select(func.max(sample.id))
            .where(sample.valid)
            .group_by(sample.wallet_id, sample.account_id)
        )
        identities = (
            select(func.max(sample.id))
            .where(sample.account_id.is_not(None))
            .group_by(sample.wallet_id)
        )
        confirms = sample.evidence["confirms_breach"].as_string()
        cited = select(confirms).where(confirms.is_not(None))
        expired = (
            delete(sample)
            .where(
                sample.timestamp < datetime.now(UTC) - timedelta(days=30),
                sample.id.not_in(latest),
                sample.id.not_in(identities),
                sample.public_id.not_in(select(LiveLossAnchor.sample_id)),
                sample.public_id.not_in(select(LiveLossOutage.sample_id)),
                sample.public_id.not_in(
                    select(LiveLossFunding.reference_sample_id).where(
                        LiveLossFunding.reference_sample_id.is_not(None)
                    )
                ),
                confirms.is_(None),
                cast(sample.public_id, String).not_in(cited),
            )
            .returning(sample.id)
        )
        with self._repo.get_session() as session:
            count = 0
            for batch in batched(row_ids, 500, strict=False):
                count += len(session.scalars(expired.where(sample.id.in_(batch))).all())
            session.commit()
        return count

    def _purge_unreferenced_signals(self, row_ids: list[int]) -> int:
        """Delete exported signals except those proving live strategy ownership."""
        referenced = exists().where(
            TradeCommand.mode == "live",
            TradeCommand.source_surface == "strategy",
            TradeCommand.signal_public_id == Signal.public_id,
        )
        purgeable = delete(Signal).where(~referenced).returning(Signal.id)
        with self._repo.get_session() as session:
            count = 0
            for batch in batched(row_ids, 500, strict=False):
                count += len(session.scalars(purgeable.where(Signal.id.in_(batch))).all())
            session.commit()
        return count

    def _group_rows(
        self,
        spec: EventTableSpec,
        table: str,
        rows: list[tuple[Any, ...]],
        exchange: str | None,
        archive_symbol: str | None,
    ) -> tuple[dict[Path, list[tuple[str, ...]]], list[int]]:
        """Convert DB rows to CSV tuples and group by output file path.

        Args:
            spec: Event table specification.
            table: Table name (for path construction).
            rows: Raw DB rows ``(id, col1, col2, ...)``.
            exchange: Optional exchange filter.
            archive_symbol: Optional archive_symbol filter.

        Returns:
            Tuple of (files_dict, row_ids) where files_dict maps
            output paths to CSV row lists, and row_ids tracks exported
            DB ids for purge.
        """
        group_map = self._build_group_map(spec)
        group_col_idx = spec.columns.index(spec.group_column) + 1 if spec.group_column else None

        files: dict[Path, list[tuple[str, ...]]] = defaultdict(list)
        row_ids: list[int] = []

        for row in rows:
            csv_values = tuple(_format_value(v) for v in row[1:])
            path = self._resolve_row_path(
                row,
                table,
                group_col_idx,
                group_map,
                exchange,
                archive_symbol,
            )
            if path is None:
                continue
            files[path].append(csv_values)
            row_ids.append(row[0])

        return files, row_ids

    def _resolve_row_path(
        self,
        row: tuple[Any, ...],
        table: str,
        group_col_idx: int | None,
        group_map: dict[str, tuple[str, str]] | None,
        exchange: str | None,
        archive_symbol: str | None,
    ) -> Path | None:
        """Determine the output CSV path for a single row.

        Returns None if the row should be skipped (unmapped FK or
        filtered out by exchange/archive_symbol).

        Args:
            row: Raw DB row ``(id, col1, col2, ...)``.
            table: Table name.
            group_col_idx: Index of the grouping column in the row,
                or None for flat tables.
            group_map: FK -> (archive_symbol, exchange) mapping.
            exchange: Optional exchange filter.
            archive_symbol: Optional archive_symbol filter.

        Returns:
            Output path, or None to skip.
        """
        ts: datetime = row[2]
        if group_col_idx is None or group_map is None:
            return _resolve_event_path(self._base_dir, table, ts.date())
        fk_value = row[group_col_idx]
        mapping = group_map.get(fk_value)
        if mapping is None:
            return None
        arch_sym, exch = mapping
        if exchange is not None and exch != exchange:
            return None
        if archive_symbol is not None and arch_sym != archive_symbol:
            return None
        return _resolve_event_path(
            self._base_dir,
            table,
            ts.date(),
            exch,
            arch_sym,
        )

    def _build_group_map(
        self,
        spec: EventTableSpec,
    ) -> dict[str, tuple[str, str]] | None:
        """Build the FK -> (archive_symbol, exchange) mapping for a table.

        Args:
            spec: Event table specification.

        Returns:
            Mapping dict, or None for flat tables.
        """
        if spec.group_column == "instrument_public_id":
            return self._repo.get_instrument_archive_map()
        if spec.group_column == "order_public_id":
            return self._repo.get_order_archive_map()
        return None


_CANDLE_AUDIT_COLUMNS = (
    "public_id",
    "timestamp",
    "known_to",
    "session_id",
    "sequence_id",
    "instrument_public_id",
    "open_at",
    "timeframe",
    "open",
    "high",
    "low",
    "close",
    "volume",
    "vwap",
    "trades",
    "source",
    "complete",
    "price_basis",
)
_SOURCELESS_CANDLE_AUDIT_COLUMNS = _CANDLE_AUDIT_COLUMNS[:-3]
"""Columns of older files. They don't say where a candle came from."""


@dataclass(frozen=True, slots=True)
class _CandleAuditSelection:
    """Filters and execution mode shared by every instrument in the export."""

    timeframe: str
    open_days: tuple[date, date] | None
    closed_only: bool
    dry_run: bool
    purge: bool


@dataclass(slots=True)
class _CandleAuditExport:
    """File and row counts and the exact rows eligible for the final purge."""

    files_written: int = 0
    rows_exported: int = 0
    row_ids: list[int] = field(default_factory=list)
    purge_keys: list[CandleArchiveKey] = field(default_factory=list)


class CandleAuditArchiver:
    """Export candle SCD2 versions to per-day CSV archive files.

    Unlike CandleCacheArchiver (which exports only the latest active
    version in polygon format), this archiver exports version history
    with temporal metadata for audit and recovery.

    Output path:
        ``data/archive/candles/{exchange}/{archive_symbol}/{year}/{date}.csv``

    Date grouping uses ``open_at`` (candle time), so a correction at T+1
    for open_at=T archives with T's day file, even for a close window.

    Files from before the columns ``source``, ``complete`` and ``price_basis``
    get them with the next export. The fields stay empty for the older rows,
    because nobody knows their values any more.
    """

    def __init__(
        self,
        repo: DatabaseRepository,
        base_dir: Path,
        *,
        closed_window: tuple[datetime, datetime] | None = None,
    ) -> None:
        """Initialize the candle audit archiver.

        Args:
            repo: Sync database repository.
            base_dir: Base data directory (e.g. ``Path("data")``).
            closed_window: Optional half-open UTC range on version closure.
        """
        self._repo = repo
        self._base_dir = base_dir
        self._closed_window = closed_window

    def export(
        self,
        *,
        exchange: str | None = None,
        archive_symbol: str | None = None,
        timeframe: str = "1m",
        day_start: date | None = None,
        day_end: date | None = None,
        closed_only: bool = False,
        dry_run: bool = False,
        purge: bool = False,
    ) -> ExportResult:
        """Export candle audit rows to CSV.

        Args:
            exchange: Filter by exchange (optional).
            archive_symbol: Filter by archive_symbol (optional).
            timeframe: Candle timeframe (e.g. ``1m``, ``1h``, ``1d``).
            day_start: First inclusive ``open_at`` day, optional with a close window.
            day_end: Last inclusive ``open_at`` day, optional with a close window.
            closed_only: Restrict to closed versions.
            dry_run: Count rows without writing files or purging versions.
            purge: Delete exported rows after publication. Requires closed_only.

        Returns:
            ExportResult with file, row, and purge counts.

        Raises:
            ValueError: If the selection is invalid, the archive directory
                does not exist for a live purge, or a destination is unsafe.
        """
        if purge and not closed_only:
            raise ValueError("Purge requires closed_only=True for candle audit")
        if self._closed_window is not None and not closed_only:
            raise ValueError("A close window requires closed_only=True for candle audit")
        if (day_start is None) != (day_end is None):
            raise ValueError("Provide both open dates for candle audit")
        if purge and not dry_run and not self._base_dir.is_dir():
            raise ValueError(
                f"Purge requires an existing archive directory: {self._base_dir} does not exist"
            )
        open_days = (day_start, day_end) if day_start is not None and day_end is not None else None
        if open_days is None and self._closed_window is None:
            raise ValueError("Provide open dates or a close window for candle audit")
        selection = _CandleAuditSelection(timeframe, open_days, closed_only, dry_run, purge)
        result = _CandleAuditExport()
        for instrument_id, (arch_sym, exch) in sorted(
            self._repo.get_instrument_archive_map().items()
        ):
            if exchange is not None and exch != exchange:
                continue
            if archive_symbol is not None and arch_sym != archive_symbol:
                continue
            self._export_instrument(instrument_id, (exch, arch_sym), selection, result)

        rows_purged = self._purge_exported(result)
        return ExportResult(
            files_written=result.files_written,
            rows_exported=result.rows_exported,
            rows_purged=rows_purged,
        )

    def _purge_exported(self, result: _CandleAuditExport) -> int:
        """Purge only collected identities after making the archive base durable."""
        if result.purge_keys:
            _fsync_base_ancestors(self._base_dir)
            return self._repo.delete_exported_closed_candles(result.purge_keys)
        if result.row_ids:
            _fsync_base_ancestors(self._base_dir)
            return self._repo.delete_rows_by_id(Candle, result.row_ids)
        return 0

    def _get_instrument_rows(
        self, instrument_id: str, selection: _CandleAuditSelection
    ) -> list[CandleArchiveRow]:
        """Select one instrument's versions using the legacy or close-time query."""
        if self._closed_window is not None:
            return self._repo.get_closed_candle_versions_for_archive(
                instrument_id, selection.timeframe, self._closed_window, selection.open_days
            )
        assert selection.open_days is not None
        day_start, day_end = selection.open_days
        return self._repo.get_candle_versions_for_archive(
            instrument_id, selection.timeframe, day_start, day_end, selection.closed_only
        )

    def _export_instrument(
        self,
        instrument_id: str,
        archive_partition: tuple[str, str],
        selection: _CandleAuditSelection,
        result: _CandleAuditExport,
    ) -> None:
        """Write one instrument's archive and collect its published row identities.

        Validates each destination before reading or writing files. A failed
        write or fsync propagates before any database purge.
        """
        db_rows = self._get_instrument_rows(instrument_id, selection)
        by_day: dict[date, list[tuple[str, ...]]] = defaultdict(list)
        for row in db_rows:
            by_day[row[7].date()].append(tuple(_format_value(value) for value in row[1:]))

        if not selection.dry_run:
            for day, rows in sorted(by_day.items()):
                self._publish_day(day, archive_partition, rows)
            if selection.purge:
                if self._closed_window is None:
                    result.row_ids.extend(row[0] for row in db_rows)
                else:
                    result.purge_keys.extend(row[:9] for row in db_rows)
        result.files_written += len(by_day)
        result.rows_exported += len(db_rows)

    def _publish_day(
        self, day: date, archive_partition: tuple[str, str], rows: list[tuple[str, ...]]
    ) -> None:
        """Publish the merged CSV and refuse conflicting windowed archive rows.

        An archived row without a source gives way to the same version with one.
        """
        path = _resolve_event_path(self._base_dir, "candles", day, *archive_partition)
        _validate_archive_destination(path, self._base_dir)
        width = len(_SOURCELESS_CANDLE_AUDIT_COLUMNS)
        exported = {row[:width] for row in rows}
        existing = [
            row
            for row in _read_candle_audit_csv(path)
            if any(row[width:]) or row[:width] not in exported
        ]
        merged = _merge_and_dedup_events(existing, rows)
        if self._closed_window is not None and len(merged) != len(set(chain(existing, rows))):
            raise ValueError(f"Conflicting candle audit versions in archive destination {path}")
        _publish_candle_audit_csv(path, merged, self._base_dir)


_TEMPORAL_ORDER = ("public_id", "timestamp", "known_to", "session_id", "sequence_id")


def _get_model_archive_columns(model: type[Any]) -> tuple[str, ...]:
    """Derive CSV column list from a model, temporal columns first.

    Ensures ``(public_id, timestamp, known_to)`` are at indices 0-2 for
    consistent merge/dedup key positioning across all archivers.

    Args:
        model: SQLAlchemy model class with TemporalMixin.

    Returns:
        Tuple of column names excluding ``id``.
    """
    temporal_set = set(_TEMPORAL_ORDER)
    domain = tuple(
        c.name for c in model.__table__.columns if c.name != "id" and c.name not in temporal_set
    )
    return (*_TEMPORAL_ORDER, *domain)


@dataclass(frozen=True, slots=True)
class StateTableSpec:
    """Configuration for a state-SCD2 table archive.

    Attributes:
        model: SQLAlchemy model class.
        group_column: Column name for exchange/symbol partitioning
            (``instrument_public_id``, ``symbol_public_id``, or None
            for flat tables).
    """

    model: type[Any]
    group_column: str | None


STATE_TABLES: dict[str, StateTableSpec] = {
    "orders": StateTableSpec(model=Order, group_column=None),
    "positions": StateTableSpec(model=Position, group_column=None),
    "instruments": StateTableSpec(model=Instrument, group_column="symbol_public_id"),
    "instrument_specs": StateTableSpec(model=InstrumentSpec, group_column=None),
    "settings": StateTableSpec(model=Setting, group_column=None),
    "symbols": StateTableSpec(model=Symbol, group_column=None),
    "symbol_aliases": StateTableSpec(model=SymbolAlias, group_column=None),
    "symbol_exchange_capabilities": StateTableSpec(
        model=SymbolExchangeCapability,
        group_column=None,
    ),
    "users": StateTableSpec(model=User, group_column=None),
    "user_login_events": StateTableSpec(model=UserLoginEvent, group_column=None),
    "market_snapshots": StateTableSpec(model=MarketSnapshot, group_column="instrument_public_id"),
    "process_runs": StateTableSpec(model=ProcessRun, group_column=None),
    "underlying_assets": StateTableSpec(model=UnderlyingAsset, group_column=None),
    "instrument_underlying_mappings": StateTableSpec(
        model=InstrumentUnderlyingMapping,
        group_column=None,
    ),
    "continuous_contract_configs": StateTableSpec(
        model=ContinuousContractConfig,
        group_column=None,
    ),
}


class StateArchiver:
    """Export state-SCD2 table rows to per-day CSV archive files.

    Handles all state-SCD2 tables (Order, Position, Instrument, Setting,
    Symbol, etc.) with full temporal metadata.  Most tables use a flat
    archive layout; Instrument and MarketSnapshot are partitioned by
    exchange and archive_symbol.

    Supports ``closed_only`` filtering and purge with Symbol anchor
    row protection.

    Attributes:
        _repo: Sync database repository.
        _base_dir: Base data directory for archive output.
    """

    def __init__(self, repo: DatabaseRepository, base_dir: Path) -> None:
        """Initialize the state archiver.

        Args:
            repo: Sync database repository.
            base_dir: Base data directory (e.g. ``Path("data")``).
        """
        self._repo = repo
        self._base_dir = base_dir

    def export(
        self,
        *,
        table: str,
        day_start: date,
        day_end: date,
        closed_only: bool = False,
        dry_run: bool = False,
        purge: bool = False,
    ) -> ExportResult:
        """Export state-SCD2 rows for a date range to CSV.

        Args:
            table: State table name (key in ``STATE_TABLES``).
            day_start: First day (inclusive) of ``timestamp`` range.
            day_end: Last day (inclusive) of ``timestamp`` range.
            closed_only: If True, only closed versions (known_to < now).
            dry_run: If True, count rows without writing files.
            purge: If True, delete exported rows from DB.
                Requires ``closed_only=True``.

        Returns:
            ExportResult with file, row, and purge counts.

        Raises:
            ValueError: If table unknown or purge without closed_only.
        """
        spec = STATE_TABLES.get(table)
        if spec is None:
            raise ValueError(f"Unknown state table: {table}")
        if purge and not closed_only:
            raise ValueError("Purge requires closed_only=True for state tables")

        columns = _get_model_archive_columns(spec.model)
        rows = self._repo.get_scd2_rows_for_archive(
            spec.model,
            columns,
            day_start,
            day_end,
            closed_only,
        )
        if not rows:
            return ExportResult(files_written=0, rows_exported=0, rows_purged=0)

        files, row_ids = self._group_rows(spec, table, columns, rows)

        if dry_run:
            return ExportResult(
                files_written=len(files),
                rows_exported=len(row_ids),
                rows_purged=0,
            )

        files_written = 0
        for path in sorted(files):
            existing_header, existing = _read_existing_csv_with_header(path)
            normalized = _normalize_rows_to_columns(existing_header, existing, columns)
            merged = _merge_and_dedup_events(normalized, files[path])
            _write_event_csv(path, columns, merged)
            files_written += 1

        rows_purged = 0
        if purge and row_ids:
            purge_ids = self._apply_purge_protection(spec, row_ids)
            rows_purged = self._repo.delete_rows_by_id(spec.model, purge_ids)

        return ExportResult(
            files_written=files_written,
            rows_exported=len(row_ids),
            rows_purged=rows_purged,
        )

    def _group_rows(
        self,
        spec: StateTableSpec,
        table: str,
        columns: tuple[str, ...],
        rows: list[tuple[Any, ...]],
    ) -> tuple[dict[Path, list[tuple[str, ...]]], list[int]]:
        """Convert DB rows to CSV tuples and group by output file path.

        Args:
            spec: State table specification.
            table: Table name (for path construction).
            columns: Column names (for index lookup).
            rows: Raw DB rows ``(id, col1, col2, ...)``.

        Returns:
            Tuple of (files_dict, row_ids).
        """
        group_map, group_col_idx, exchange_col_idx = self._build_group_context(
            spec,
            columns,
        )

        files: dict[Path, list[tuple[str, ...]]] = defaultdict(list)
        row_ids: list[int] = []

        for row in rows:
            csv_values = tuple(_format_value(v) for v in row[1:])
            path = self._resolve_row_path(
                row,
                table,
                group_map,
                group_col_idx,
                exchange_col_idx,
            )
            if path is None:
                continue
            files[path].append(csv_values)
            row_ids.append(row[0])

        return files, row_ids

    def _build_group_context(
        self,
        spec: StateTableSpec,
        columns: tuple[str, ...],
    ) -> tuple[dict[str, tuple[str, str]] | dict[str, str] | None, int | None, int | None]:
        """Build grouping context for path resolution.

        Returns:
            Tuple of (group_map, group_col_idx, exchange_col_idx).
        """
        if spec.group_column is None:
            return None, None, None
        group_col_idx = columns.index(spec.group_column) + 1
        if spec.group_column == "instrument_public_id":
            return self._repo.get_instrument_archive_map(), group_col_idx, None
        if spec.group_column == "symbol_public_id":
            exchange_col_idx = columns.index("exchange") + 1
            return self._repo.get_archive_symbols(), group_col_idx, exchange_col_idx
        raise ValueError(f"Unknown group_column: {spec.group_column}")

    def _resolve_row_path(
        self,
        row: tuple[Any, ...],
        table: str,
        group_map: dict[str, tuple[str, str]] | dict[str, str] | None,
        group_col_idx: int | None,
        exchange_col_idx: int | None,
    ) -> Path | None:
        """Determine the output CSV path for a single state row.

        Args:
            row: Raw DB row ``(id, col1, col2, ...)``.
            table: Table name.
            group_map: FK mapping, or None for flat.
            group_col_idx: Index of grouping column in row.
            exchange_col_idx: Index of exchange column (symbol partition).

        Returns:
            Output path, or None to skip.
        """
        ts: datetime = row[2]
        if group_col_idx is None or group_map is None:
            return _resolve_event_path(self._base_dir, table, ts.date())
        fk_value = row[group_col_idx]
        if exchange_col_idx is not None:
            arch_sym = group_map.get(fk_value)
            if arch_sym is None:
                return None
            exch: str = row[exchange_col_idx]
            return _resolve_event_path(self._base_dir, table, ts.date(), exch, str(arch_sym))
        mapping = group_map.get(fk_value)
        if mapping is None or not isinstance(mapping, tuple):
            return None
        arch_sym_str, exch = mapping
        return _resolve_event_path(self._base_dir, table, ts.date(), exch, arch_sym_str)

    def _apply_purge_protection(
        self,
        spec: StateTableSpec,
        row_ids: list[int],
    ) -> list[int]:
        """Filter row IDs for purge, applying anchor protection for Symbol.

        Symbol anchor rows (first version per public_id) are excluded
        from purge to preserve archive_symbol stability.

        Args:
            spec: State table specification.
            row_ids: All exported row IDs.

        Returns:
            Filtered row IDs safe to purge.
        """
        if spec.model is not Symbol:
            return row_ids
        anchor_ids = self._repo.get_symbol_anchor_ids()
        return [rid for rid in row_ids if rid not in anchor_ids]


_ALL_TABLE_SPECS: dict[str, type[Any]] = {
    **{name: spec.model for name, spec in EVENT_TABLES.items()},
    **{name: spec.model for name, spec in STATE_TABLES.items()},
    "candles": Candle,
}

_TRADE_PRODUCTION_ARCHIVE_COLUMNS = (
    "public_id",
    "timestamp",
    "known_to",
    "session_id",
    "sequence_id",
    "instrument_public_id",
    "trade_id",
    "executed_at",
    "price",
    "size",
    "side",
    "id",
)
_DEFAULT_RESTORE_BATCH_SIZE = 10_000

type _ArchiveKey = tuple[str, datetime, datetime]
type _ArchiveValue = JsonValue | datetime
type _ArchiveParser = Callable[[str], _ArchiveValue]


def _parser_for_column(col_type: Any) -> _ArchiveParser:
    """Return a CSV string parser for a SQLAlchemy column type.

    Handles TypeDecorator wrapping (TZDateTime, UUIDColumn) and
    standard SQLAlchemy types.

    Args:
        col_type: SQLAlchemy column type instance.

    Returns:
        Function that converts a CSV string to the correct Python type.
    """
    if isinstance(col_type, TypeDecorator):
        impl = col_type.impl
        if impl is DateTime or isinstance(impl, DateTime):
            return _parse_datetime_csv
        return _parse_str_csv
    if isinstance(col_type, Float):
        return _parse_float_csv
    if isinstance(col_type, Integer):
        return _parse_int_csv
    if isinstance(col_type, Boolean):
        return _parse_bool_csv
    if isinstance(col_type, JSON):
        return _parse_json_csv
    if isinstance(col_type, DateTime):
        return _parse_datetime_csv
    return _parse_str_csv


def _parse_str_csv(s: str) -> str | None:
    return s if s else None


def _parse_datetime_csv(s: str) -> datetime | None:
    """Parse one timezone-aware CSV datetime, including PostgreSQL's max sentinel.

    PostgreSQL renders ``9999-12-31 23:59:59+00`` as
    ``10000-01-01 00:59:59+01`` in a Europe/Warsaw session. Python cannot
    construct year 10000, so only an overflow value that resolves exactly
    to the known open-ended sentinel is accepted.

    Args:
        s: CSV datetime text, or an empty string for NULL.

    Returns:
        A timezone-aware datetime, the canonical open-ended sentinel, or None.

    Raises:
        ValueError: If the value is naive, malformed, or an unsupported
            out-of-range datetime.
    """
    if not s:
        return None
    try:
        parsed = datetime.fromisoformat(s)
    except ValueError as exc:
        return _parse_overflow_datetime_csv(s, exc)
    if parsed.tzinfo is None or parsed.utcoffset() is None:
        raise ValueError(f"CSV datetime must include a UTC offset: {s!r}")
    return parsed


def _parse_overflow_datetime_csv(s: str, cause: ValueError) -> datetime:
    """Recognize only the timezone-rendered form of the maximum known-to instant.

    Args:
        s: CSV datetime text rejected by ``datetime.fromisoformat``.
        cause: Original parser failure retained as exception context.

    Returns:
        ``KNOWN_TO_MAX`` when the overflow text denotes that exact instant.

    Raises:
        ValueError: If the text denotes any other invalid or overflow instant.
    """
    overflow_prefix = "10000-01-01"
    if not s.startswith(overflow_prefix):
        raise ValueError(f"Invalid CSV datetime: {s!r}") from cause
    synthetic = f"2000-01-01{s[len(overflow_prefix):]}"
    try:
        comparable = datetime.fromisoformat(synthetic)
    except ValueError:
        raise ValueError(f"Invalid CSV datetime: {s!r}") from cause
    sentinel = datetime(1999, 12, 31, 23, 59, 59, tzinfo=UTC)
    if comparable.tzinfo is None or comparable.astimezone(UTC) != sentinel:
        raise ValueError(f"Unsupported overflow CSV datetime: {s!r}") from cause
    return KNOWN_TO_MAX


def _parse_float_csv(s: str) -> float | None:
    return float(s) if s else None


def _parse_int_csv(s: str) -> int | None:
    return int(s) if s else None


def _parse_bool_csv(s: str) -> bool | None:
    if not s:
        return None
    return s in ("True", "1", "true")


def _parse_json_csv(s: str) -> JsonValue:
    return json.loads(s) if s else None


def _build_column_parsers(
    model: type[Any],
    header: list[str],
) -> list[_ArchiveParser]:
    """Build a list of CSV value parsers matching the CSV header order.

    Args:
        model: SQLAlchemy model class.
        header: CSV header column names.

    Returns:
        List of parser functions, one per header column.
    """
    table_cols = {c.name: c for c in model.__table__.columns}
    unknown = [name for name in header if name not in table_cols]
    if unknown:
        raise ValueError(
            f"CSV header contains unknown columns for {model.__tablename__}: {unknown}"
        )
    return [_parser_for_column(table_cols[name].type) for name in header]


def _restore_headers_for_table(table: str) -> list[tuple[str, ...]]:
    """Return every explicitly supported complete header for one table.

    The production trade exporter has a versioned full-row header that
    includes ``id``. The legacy in-application event exporter remains an
    accepted plain-CSV format. No other permutations are inferred.

    Args:
        table: Valid archive restore table name.

    Returns:
        One or more exact complete headers accepted for the table.

    Raises:
        ValueError: If no restore header is defined for the table.
    """
    if table == "trades":
        return [_TRADE_PRODUCTION_ARCHIVE_COLUMNS, EVENT_TABLES[table].columns]
    event_spec = EVENT_TABLES.get(table)
    if event_spec is not None:
        return [event_spec.columns]
    if table == "candles":
        return [_CANDLE_AUDIT_COLUMNS, _SOURCELESS_CANDLE_AUDIT_COLUMNS]
    state_spec = STATE_TABLES.get(table)
    if state_spec is not None:
        return [_get_model_archive_columns(state_spec.model)]
    raise ValueError(f"No archive header is defined for restore table: {table}")


def _open_archive_text(path: Path) -> TextIO:
    """Open one supported archive as a streaming UTF-8 text reader.

    Args:
        path: Plain ``.csv`` or zstd-compressed ``.csv.zst`` path.

    Returns:
        A text stream suitable for ``csv.reader``.

    Raises:
        ValueError: If the archive extension is unsupported.
    """
    if path.name.endswith(".csv.zst"):
        return zstd.open(path, mode="rt", encoding="utf-8", newline="")
    if path.suffix == ".csv":
        return path.open(encoding="utf-8", newline="")
    raise ValueError(f"Unsupported archive extension for {path}; expected .csv or .csv.zst")


def _iter_archive_batches(
    rows: Iterable[list[str]],
    *,
    width: int,
    batch_size: int,
) -> Iterator[list[tuple[str, ...]]]:
    """Yield validated CSV rows in bounded batches.

    Args:
        rows: Streaming CSV data rows after the header.
        width: Exact field count required by the validated header.
        batch_size: Maximum rows retained in one batch.

    Yields:
        Lists containing at most ``batch_size`` immutable raw rows.

    Raises:
        ValueError: If any row has a different field count from the header.
    """
    batch: list[tuple[str, ...]] = []
    for line_number, row in enumerate(rows, start=2):
        if len(row) != width:
            raise ValueError(f"CSV row {line_number} has {len(row)} fields; expected {width}")
        batch.append(tuple(row))
        if len(batch) == batch_size:
            yield batch
            batch = []
    if batch:
        yield batch


def _archive_key(raw: tuple[str, ...]) -> _ArchiveKey:
    """Parse and canonicalize one positional archive identity.

    Args:
        raw: Validated raw CSV row with the temporal identity first.

    Returns:
        ``(public_id, timestamp, known_to)`` with both instants in UTC.

    Raises:
        ValueError: If any temporal identity field is empty or invalid.
    """
    public_id = raw[0]
    timestamp = _parse_datetime_csv(raw[1])
    known_to = _parse_datetime_csv(raw[2])
    if not public_id or timestamp is None or known_to is None:
        raise ValueError("CSV temporal identity fields must be non-empty")
    return (public_id, timestamp.astimezone(UTC), known_to.astimezone(UTC))


class ExecutionRestoreUnsupportedError(RuntimeError):
    """Raised when an archive restore targets the executions ledger.

    Executions carry the immutable certification scope
    (``wallet_public_id``, ``exchange``, ``mode``) and the per-scope
    commit-ordered ``scope_sequence`` counter. The generic audit restore
    is a direct bulk insert that bypasses the per-wallet execution fence
    and the ``committed max + 1`` allocation protocol entirely — it could
    reintroduce a certified sequence at or below an existing anchor
    watermark or captured boundary, silently corrupting the counted
    range proof. Restoring executions requires an anchor-aware offline
    reconstruction protocol (validate scope counters against active
    anchors and the live tip under the fence) that does not exist yet;
    until it does, restore fails closed with this error.
    """


class UserRestoreUnsupportedError(RuntimeError):
    """Raised when an archive restore targets the ``users`` table.

    Every principal may carry an active ``user_trading_caps`` row defining
    what it is allowed to trade, and ``user_trading_caps`` is in neither
    ``EVENT_TABLES`` nor ``STATE_TABLES`` — it is never archived, so an
    audit restore cannot bring those caps back. Restoring ``users`` alone
    into a database whose caps rows are absent would reintroduce
    restricted principals without their caps (which the caps enforcer
    treats as unlimited on paper and unprovisioned on live). Restoring
    users requires a paired protocol that archives and restores trading
    caps atomically with the user rows; until that protocol exists,
    restore fails closed with this error.
    """


@dataclass(slots=True)
class RestoreResult:
    """Result of an archive restore operation.

    Attributes:
        files_processed: Number of CSV files read.
        rows_inserted: Number of rows inserted into DB.
        rows_skipped: Number of exact archive identities already present.
        skipped_known_to_differs: Candle rows skipped because the database
            already stores their version with another ``known_to``.
        rows_without_source: Candle rows read from archives that don't say
            where a candle came from, inserted or not.
    """

    files_processed: int
    rows_inserted: int
    rows_skipped: int
    skipped_known_to_differs: int = 0
    rows_without_source: int = 0


class ArchiveRestorer:
    """Restore archived CSV data back into the database.

    Supports audit restore (full history with temporal metadata) for
    all table types EXCEPT two that fail closed: ``executions`` raises
    :class:`ExecutionRestoreUnsupportedError` (the direct insert would
    bypass the execution fence and the scope counter protocol), and
    ``users`` raises :class:`UserRestoreUnsupportedError` (the paired
    ``user_trading_caps`` rows are not archived, so restored accounts
    would lose their trading limits).
    Deduplicates against existing rows by
    ``(public_id, timestamp, known_to)`` to prevent double-inserts.
    Candle batches are classified and inserted under the candle writer
    fence by version identity ``(public_id, timestamp)`` instead, so an
    archived copy never re-activates a version the database has closed.
    Older candle archives don't name the source of a version. Such a version
    is stored as not complete, so no reader takes it for a proven candle.

    Attributes:
        _repo: Sync database repository.
        _batch_size: Maximum CSV rows retained and inserted per batch.
        _rows_without_source: Candle rows without a source in this restore.
    """

    def __init__(
        self,
        repo: DatabaseRepository,
        *,
        batch_size: int = _DEFAULT_RESTORE_BATCH_SIZE,
    ) -> None:
        """Initialize the archive restorer.

        Args:
            repo: Sync database repository.
            batch_size: Maximum rows parsed and inserted per batch.

        Raises:
            ValueError: If ``batch_size`` is not positive.
        """
        if batch_size <= 0:
            raise ValueError("Archive restore batch_size must be positive")
        self._repo = repo
        self._batch_size = batch_size
        self._rows_without_source = 0

    def restore(
        self,
        *,
        table: str,
        paths: list[Path],
        source: str = "audit",
    ) -> RestoreResult:
        """Restore archived rows from plain or zstd-compressed CSV files.

        Args:
            table: Table name (must be a known event, state, or candle table).
            paths: List of ``.csv`` or ``.csv.zst`` paths to restore.
            source: Restore mode — ``audit`` for full history.

        Returns:
            RestoreResult with counts.

        Raises:
            ValueError: If table unknown or source not supported.
            UserRestoreUnsupportedError: If the table is ``users`` —
                ``user_trading_caps`` is not archived, so restored
                accounts would return without their trading caps.
            ExecutionRestoreUnsupportedError: If the table is
                ``executions`` — the direct insert would bypass the
                execution fence and the scope counter protocol.
        """
        model = _ALL_TABLE_SPECS.get(table)
        if model is None:
            raise ValueError(f"Unknown table for restore: {table}")
        if model is User:
            raise UserRestoreUnsupportedError(
                "user archive restore is refused: user_trading_caps is not an "
                "archived table, so restoring users alone would reintroduce "
                "principals without their trading caps; a paired users+caps "
                "archive protocol is required before users can be restored"
            )
        if model is Execution:
            raise ExecutionRestoreUnsupportedError(
                "execution archive restore is refused: the audit restore's "
                "direct insert bypasses the per-wallet execution fence and "
                "the scope_sequence counter protocol and could reintroduce "
                "a certified sequence at or below an existing anchor "
                "watermark; an anchor-aware offline reconstruction protocol "
                "is required before executions can be restored"
            )
        if source != "audit":
            raise ValueError(f"Restore source '{source}' not yet supported (use 'audit')")

        expected_headers = _restore_headers_for_table(table)
        self._rows_without_source = 0
        total_inserted = 0
        total_skipped = 0
        total_differs = 0
        files_processed = 0

        for path in paths:
            inserted, skipped, differs = self._restore_file(
                model,
                path,
                expected_headers,
            )
            total_inserted += inserted
            total_skipped += skipped
            total_differs += differs
            files_processed += 1

        return RestoreResult(
            files_processed=files_processed,
            rows_inserted=total_inserted,
            rows_skipped=total_skipped,
            skipped_known_to_differs=total_differs,
            rows_without_source=self._rows_without_source,
        )

    def _restore_file(
        self,
        model: type[Any],
        path: Path,
        expected_headers: Sequence[tuple[str, ...]],
    ) -> tuple[int, int, int]:
        """Stream one validated archive file into bounded database batches.

        Args:
            model: SQLAlchemy model class.
            path: Plain or zstd-compressed CSV file path.
            expected_headers: Exact complete layouts accepted for the table.

        Returns:
            Tuple of (rows_inserted, rows_skipped, skipped_known_to_differs).

        Raises:
            ValueError: If the header or a row width violates the archive format.
        """
        with _open_archive_text(path) as handle:
            reader = csv.reader(handle, strict=True)
            header = next(reader, None)
            if header is None:
                raise ValueError(f"Archive {path} is missing CSV header for {model.__tablename__}")
            if tuple(header) not in expected_headers:
                raise ValueError(
                    f"CSV header mismatch for {model.__tablename__}: "
                    f"expected {expected_headers!r}, got {tuple(header)!r}"
                )
            parsers = _build_column_parsers(model, header)
            inserted = 0
            skipped = 0
            differs = 0
            for raw_rows in _iter_archive_batches(
                reader,
                width=len(header),
                batch_size=self._batch_size,
            ):
                batch_inserted, batch_skipped, batch_differs = self._restore_batch(
                    model,
                    header,
                    parsers,
                    raw_rows,
                )
                inserted += batch_inserted
                skipped += batch_skipped
                differs += batch_differs
        return inserted, skipped, differs

    def _restore_batch(
        self,
        model: type[Any],
        header: list[str],
        parsers: list[_ArchiveParser],
        raw_rows: list[tuple[str, ...]],
    ) -> tuple[int, int, int]:
        """Deduplicate, parse, and insert one bounded archive batch.

        Candle batches go to the fenced version-identity restore. Within one
        batch, the copy of a version with the earliest ``known_to`` is the one
        offered, so a closed copy wins over an active copy of the same version.

        Args:
            model: SQLAlchemy model class.
            header: Previously validated exact column names.
            parsers: Typed CSV parsers aligned with ``header``.
            raw_rows: At most the configured number of validated raw rows.

        Returns:
            Tuple of (rows_inserted, rows_skipped, skipped_known_to_differs).
        """
        if model is Candle:
            return self._restore_candle_batch(header, parsers, raw_rows)
        candidate_keys = [_archive_key(raw) for raw in raw_rows]
        existing_keys = self._repo.get_existing_archive_keys(model, candidate_keys)
        seen_keys = set(existing_keys)
        new_rows: list[dict[str, _ArchiveValue]] = []
        skipped = 0
        for raw, key in zip(raw_rows, candidate_keys, strict=True):
            if key in seen_keys:
                skipped += 1
                continue
            row = {
                name: parser(value)
                for name, parser, value in zip(header, parsers, raw, strict=True)
            }
            new_rows.append(row)
            seen_keys.add(key)
        inserted = self._repo.bulk_insert_from_archive(model, new_rows)
        return inserted, skipped, 0

    def _restore_candle_batch(
        self,
        header: list[str],
        parsers: list[_ArchiveParser],
        raw_rows: list[tuple[str, ...]],
    ) -> tuple[int, int, int]:
        """Restore one candle batch by version identity under the candle writer fence.

        The column ``source`` has no value for unknown. A version without one gets
        the default of the column, but it isn't stored as complete.

        Args:
            header: Previously validated exact column names.
            parsers: Typed CSV parsers aligned with ``header``.
            raw_rows: At most the configured number of validated raw rows.

        Returns:
            Tuple of (rows_inserted, rows_skipped, skipped_known_to_differs).
        """
        ordered = sorted(raw_rows, key=_archive_key)
        rows: list[dict[str, object]] = [
            {name: parser(value) for name, parser, value in zip(header, parsers, raw, strict=True)}
            for raw in ordered
        ]
        for row in rows:
            if not row.get("source"):
                row.update(source="native", complete=False)
                self._rows_without_source += 1
        counts = self._repo.restore_candle_archive_batch(rows)
        return counts.inserted, counts.skipped_exact, counts.skipped_known_to_differs
