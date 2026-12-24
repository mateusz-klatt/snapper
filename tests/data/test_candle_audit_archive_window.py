"""Exercise the candle audit close window from the CLI through SQLite and CSV."""

import csv
from collections.abc import Iterator
from datetime import UTC
from datetime import date
from datetime import datetime
from datetime import timedelta
from pathlib import Path

import pytest
from sqlalchemy import select
from typer.testing import CliRunner
from typer.testing import Result

from snapper.cli.app import app
from snapper.data import archiver as archive_module
from snapper.data.models import KNOWN_TO_MAX
from snapper.data.models import Candle
from snapper.data.models import Instrument
from snapper.data.models import Symbol
from snapper.data.repository import DatabaseRepository

_OPEN_AT = datetime(2024, 1, 10, 10, tzinfo=UTC)
_SINCE = datetime(2024, 2, 1, 12, 34, 56, 123456, tzinfo=UTC)
_UNTIL = _SINCE + timedelta(days=7)
_TICK = timedelta(microseconds=1)


@pytest.fixture
def candle_repo(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Iterator[DatabaseRepository]:
    """Point the real archive command at a database owned only by this test."""
    db_url = f"sqlite+aiosqlite:///{tmp_path / 'audit.db'}"
    monkeypatch.setenv("DB_URL", db_url)
    repo = DatabaseRepository(db_url)
    try:
        repo.create_all()
        with repo.get_session() as session:
            session.add(
                Symbol(
                    public_id="sym-btc",
                    native_symbol="BTC-USD",
                    base="BTC",
                    quote="USD",
                    asset_type="crypto",
                    session_id="test",
                    sequence_id=1,
                    timestamp=_OPEN_AT,
                    created_at=_OPEN_AT,
                )
            )
            session.add(
                Instrument(
                    public_id="inst-btc",
                    symbol_public_id="sym-btc",
                    exchange="polygon",
                    session_id="test",
                    sequence_id=2,
                    timestamp=_OPEN_AT,
                )
            )
            session.commit()
        yield repo
    finally:
        repo.dispose()


def _add_version(
    repo: DatabaseRepository,
    sequence_id: int,
    open_at: datetime,
    known_to: datetime,
    timeframe: str = "1m",
) -> int:
    """Insert a candle version and return its physical row ID."""
    with repo.get_session() as session:
        candle = Candle(
            public_id=f"candle-{open_at.day}-{timeframe}",
            instrument_public_id="inst-btc",
            open_at=open_at,
            timeframe=timeframe,
            open=100.0,
            high=110.0,
            low=90.0,
            close=105.0,
            volume=1234.0,
            session_id="test",
            sequence_id=sequence_id,
            timestamp=min(known_to - _TICK, _UNTIL + _TICK),
            known_to=known_to,
        )
        session.add(candle)
        session.flush()
        row_id = candle.id
        session.commit()
        return row_id


def _archive_window(
    output_dir: Path,
    *,
    since: datetime = _SINCE,
    until: datetime = _UNTIL,
    open_at_args: tuple[str, ...] = (),
    dry_run: bool = False,
) -> Result:
    """Run the incremental archive command with purge enabled."""
    return CliRunner().invoke(
        app,
        [
            "archive",
            "--table",
            "candles-audit",
            "--timeframe",
            "1m",
            "--closed-only",
            "--closed-since",
            since.isoformat(),
            "--closed-until",
            until.isoformat(),
            "--output-dir",
            str(output_dir),
            "--purge",
            *open_at_args,
            *(["--dry-run"] if dry_run else []),
        ],
    )


def _stored_versions(repo: DatabaseRepository) -> dict[int, datetime]:
    """Read every stored version by sequence ID and validity end."""
    with repo.get_session() as session:
        rows = session.execute(select(Candle.sequence_id, Candle.known_to))
        return {row.sequence_id: row.known_to for row in rows}


def _archived_sequences(output_dir: Path) -> list[int]:
    """Read sequence IDs from the actual written archive files."""
    sequences: list[int] = []
    for path in output_dir.rglob("*.csv"):
        with path.open(encoding="utf-8", newline="") as handle:
            sequences.extend(int(row["sequence_id"]) for row in csv.DictReader(handle))
    return sorted(sequences)


@pytest.mark.parametrize(
    ("open_at_args", "expected"),
    [
        ((), [2, 3, 5, 9]),
        (("--from", "2024-01-10", "--to", "2024-01-10"), [2, 3]),
    ],
)
def test_close_window_exports_and_purges_the_same_versions(
    candle_repo: DatabaseRepository,
    tmp_path: Path,
    open_at_args: tuple[str, ...],
    expected: list[int],
) -> None:
    """Use inclusive since and exclusive until, further restricted by optional candle dates."""
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE - _TICK)
    _add_version(candle_repo, 2, _OPEN_AT, _SINCE)
    _add_version(candle_repo, 3, _OPEN_AT, _UNTIL - _TICK)
    _add_version(candle_repo, 4, _OPEN_AT, _UNTIL)
    _add_version(candle_repo, 5, _OPEN_AT - timedelta(days=1), _SINCE + _TICK)
    _add_version(candle_repo, 6, _OPEN_AT, KNOWN_TO_MAX)
    _add_version(candle_repo, 7, _OPEN_AT, _SINCE, timeframe="5m")
    _add_version(candle_repo, 8, _OPEN_AT, _UNTIL + _TICK)
    _add_version(candle_repo, 9, _OPEN_AT + timedelta(days=1), _SINCE + _TICK)
    before = _stored_versions(candle_repo)

    result = _archive_window(tmp_path, open_at_args=open_at_args)

    assert result.exit_code == 0, result.output
    assert f"({len(expected)} purged)" in result.output
    assert _archived_sequences(tmp_path) == expected
    assert _stored_versions(candle_repo) == {
        sequence_id: known_to
        for sequence_id, known_to in before.items()
        if sequence_id not in expected
    }


def test_close_window_never_exports_current_version(
    candle_repo: DatabaseRepository, tmp_path: Path
) -> None:
    """Leave the sentinel inside the window alone while exporting finite validity ends."""
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    _add_version(candle_repo, 2, _OPEN_AT, KNOWN_TO_MAX)
    _add_version(candle_repo, 3, _OPEN_AT + timedelta(days=1), datetime(2090, 1, 1, tzinfo=UTC))

    result = _archive_window(tmp_path, until=KNOWN_TO_MAX + _TICK)

    assert result.exit_code == 0, result.output
    assert _archived_sequences(tmp_path) == [1, 3]
    assert _stored_versions(candle_repo) == {2: KNOWN_TO_MAX}


def test_close_window_dry_run_leaves_files_and_versions_untouched(
    candle_repo: DatabaseRepository, tmp_path: Path
) -> None:
    """Report only matching rows in a dry run, even when purge is requested."""
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    _add_version(candle_repo, 2, _OPEN_AT, _UNTIL)
    output_dir = tmp_path / "missing-archive"

    result = _archive_window(output_dir, dry_run=True)

    assert result.exit_code == 0, result.output
    assert "1 rows in 1 files" in result.output
    assert "purged" not in result.output
    assert not output_dir.exists()
    assert _stored_versions(candle_repo) == {1: _SINCE, 2: _UNTIL}


@pytest.mark.parametrize(
    ("open_bounds", "closed_window", "message"),
    [
        ((date(2024, 1, 10), None), None, "both open dates"),
        ((None, None), None, "open dates or a close window"),
        ((None, None), (_SINCE, _UNTIL), "requires closed_only=True"),
    ],
)
def test_candle_archiver_refuses_incomplete_or_unsupported_filters(
    candle_repo: DatabaseRepository,
    tmp_path: Path,
    open_bounds: tuple[date | None, date | None],
    closed_window: tuple[datetime, datetime] | None,
    message: str,
) -> None:
    """Validate the selection before a direct archive call can read or write data."""
    archiver = archive_module.CandleAuditArchiver(
        candle_repo, tmp_path, closed_window=closed_window
    )

    with pytest.raises(ValueError, match=message):
        archiver.export(day_start=open_bounds[0], day_end=open_bounds[1])


def test_adjacent_close_windows_preserve_the_same_daily_archive(
    candle_repo: DatabaseRepository, tmp_path: Path
) -> None:
    """Archive adjacent weeks into one candle day without losing previously purged rows."""
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    _add_version(candle_repo, 2, _OPEN_AT, _UNTIL)
    next_until = _UNTIL + timedelta(days=7)

    first = _archive_window(tmp_path)
    assert first.exit_code == 0, first.output
    assert _stored_versions(candle_repo) == {2: _UNTIL}
    assert _archived_sequences(tmp_path) == [1]

    second = _archive_window(tmp_path, since=_UNTIL, until=next_until)
    assert second.exit_code == 0, second.output
    assert _stored_versions(candle_repo) == {}
    files = list(tmp_path.rglob("*.csv"))
    assert [path.name for path in files] == ["2024-01-10.csv"]
    assert _archived_sequences(tmp_path) == [1, 2]
    archived = files[0].read_bytes()

    _add_version(candle_repo, 2, _OPEN_AT, _UNTIL)
    retry = _archive_window(tmp_path, since=_UNTIL, until=next_until)
    assert retry.exit_code == 0, retry.output
    assert _stored_versions(candle_repo) == {}
    assert files[0].read_bytes() == archived


def test_close_window_purge_survives_a_reused_sqlite_row_id(
    candle_repo: DatabaseRepository, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Keep an unexported replacement version that reuses an exported SQLite row ID."""
    original_id = _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    original_publish = archive_module._publish_candle_audit_csv

    def publish_then_replace_row(path: Path, rows: list[tuple[str, ...]], base_dir: Path) -> None:
        """Interleave another purge and insert after the archive file reaches disk."""
        original_publish(path, rows, base_dir)
        assert candle_repo.delete_rows_by_id(Candle, [original_id]) == 1
        replacement_id = _add_version(candle_repo, 2, _OPEN_AT, _SINCE + _TICK)
        assert replacement_id == original_id

    monkeypatch.setattr(archive_module, "_publish_candle_audit_csv", publish_then_replace_row)

    result = _archive_window(tmp_path)

    assert result.exit_code == 0, result.output
    assert _archived_sequences(tmp_path) == [1]
    assert _stored_versions(candle_repo) == {2: _SINCE + _TICK}


def _forget_sources(output_dir: Path) -> None:
    """Turn the written archive into one from before the source of a candle was kept."""
    [path] = output_dir.rglob("*.csv")
    with path.open(encoding="utf-8", newline="") as handle:
        rows = [row[:15] for row in csv.reader(handle)]
    with path.open("w", encoding="utf-8", newline="") as handle:
        csv.writer(handle, lineterminator="\n").writerows(rows)


def test_close_window_gives_an_archived_version_its_source(
    candle_repo: DatabaseRepository, tmp_path: Path
) -> None:
    """Finish a purge that stopped before the archive kept the source of a candle.

    Given: A version in an older file, which is still in the DB as well.
    When: The same window is exported and purged again.
    Then: It isn't a conflict. The file has the version once, now with its source.
    """
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    assert _archive_window(tmp_path).exit_code == 0
    _forget_sources(tmp_path)
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)

    result = _archive_window(tmp_path)

    assert result.exit_code == 0, result.output
    assert _stored_versions(candle_repo) == {}
    [path] = tmp_path.rglob("*.csv")
    with path.open(encoding="utf-8", newline="") as handle:
        [row] = csv.DictReader(handle)
    assert (row["source"], row["complete"], row["price_basis"]) == ("native", "True", "")


@pytest.mark.parametrize("has_sources", [True, False])
@pytest.mark.parametrize("existing_archive", [False, True])
def test_close_window_refuses_conflicting_archive_versions(
    candle_repo: DatabaseRepository, tmp_path: Path, existing_archive: bool, has_sources: bool
) -> None:
    """Keep DB and CSV data intact when two rows with the same temporal key differ."""
    _add_version(candle_repo, 1, _OPEN_AT, _SINCE)
    if existing_archive:
        initial = _archive_window(tmp_path)
        assert initial.exit_code == 0, initial.output
        assert _archived_sequences(tmp_path) == [1]
        if not has_sources:
            _forget_sources(tmp_path)
    _add_version(candle_repo, 2, _OPEN_AT, _SINCE)
    before = _stored_versions(candle_repo)
    archive_before = {path: path.read_bytes() for path in tmp_path.rglob("*.csv")}

    result = _archive_window(tmp_path)

    assert result.exit_code != 0
    assert "conflict" in f"{result.output} {result.exception}".lower()
    assert _stored_versions(candle_repo) == before
    assert {path: path.read_bytes() for path in tmp_path.rglob("*.csv")} == archive_before
