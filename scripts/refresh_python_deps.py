"""Refresh Python dependency constraints and the lock without fighting upstream pins.

``poetry up --latest`` raises every direct constraint's floor to the newest
release and rewrites ranged caps into open caret ranges. That breaks in two
cases:

1. One of our dependencies pins another of our direct dependencies to an EXACT
   version: ccxt 4.5.67 requires ``aiohttp==3.14.1``, so bumping our own
   ``aiohttp`` floor to ``^3.14.2`` makes the solver unsatisfiable::

       because snapper depends on both aiohttp (^3.14.2) and ccxt (^4.5.67),
       version solving failed

   Worse, ``poetry up`` has already rewritten ``pyproject.toml`` by the time the
   solve fails, leaving the tree wedged.
2. One of our own direct dependencies in ``pyproject.toml`` carries an explicit
   upper-bound cap (such as ``aioapns = ">=4.0,<4.1"``) or exact pin to guard
   wrapped internals; ``poetry up --latest`` silently loosens ``>=4.0,<4.1``
   into ``^4.0``.

This script DERIVES the set of constraints that must not be auto-bumped instead
of hard-coding package names: it combines direct dependencies that some other
locked package pins exactly with direct dependencies whose own ``pyproject.toml``
constraint carries an explicit upper bound (``<`` / ``<=``) or exact pin, and
excludes exactly those from the constraint bump. Nothing here names a specific
library, so the exclusion set follows the dependency graph and declared caps
automatically, while the lock refresh still moves patch versions within any
retained range.

Minimum release age
-------------------

A refresh adopts only releases at least ``MIN_RELEASE_AGE_DAYS`` old, the same
window Dependabot and the frontend's pnpm configuration use (see
``scripts.release_age``). Both Poetry calls run with
``POETRY_SOLVER_MIN_RELEASE_AGE`` set, so Poetry hides every newer release from
its solver. When the newest release is too young, Poetry takes the newest
eligible release instead, so a package is never frozen just because its latest
release is recent.

A locked version that is itself still younger than the window was adopted
deliberately: by an owner waiver, a security update, or a hand-made bump. Such
a package is held exactly where it is. It is left out of both the constraint
bump and the lock refresh, so the age filter can neither lower its floor nor
move it. A package whose age cannot be read from PyPI is held the same way.

The bump runs ``poetry up --latest --dry-run`` and applies only the constraint
strings that rise. The plugin's own lock step would re-solve every package,
including held ones, so it is never run. The lock is then refreshed with
``poetry update --lock`` for every unheld package. Running the script twice in a
row therefore changes nothing the second time. If the lock refresh fails, both
files are restored byte for byte.
"""

import json
import os
import re
import subprocess
import sys
import tomllib
import urllib.parse
import urllib.request
from collections.abc import Callable
from collections.abc import Mapping
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from typing import Final
from typing import NamedTuple

from scripts.release_age import MIN_RELEASE_AGE_DAYS
from scripts.release_age import parse_timestamp
from scripts.release_age import release_cutoff
from snapper.core.json_types import JsonValue

_LOCKFILE_NAME: Final = "poetry.lock"
_PROJECT_FILE_NAME: Final = "pyproject.toml"
_EXACT_PREFIXES: Final[tuple[str, ...]] = (">=", "<=", "^", "~", ">", "<", "!=", "*")
_PYPI_RELEASE_URL: Final = "https://pypi.org/pypi/{name}/{version}/json"
_FETCH_TIMEOUT_SECONDS: Final = 30
_FETCH_WORKERS: Final = 16
_USER_AGENT: Final = "snapper-refresh-python-deps"
_RELEASE_AGE_ENV: Final = "POETRY_SOLVER_MIN_RELEASE_AGE"
_MAIN_TABLE: Final = "tool.poetry.dependencies"
_RELEASE_SEGMENT_RE: Final = re.compile(r"\d+(?:\.\d+)*")
_TABLE_HEADER_RE: Final = re.compile(r"^\s*\[\[?(?P<name>[^\[\]]+)\]\]?\s*(?:#.*)?$")

type ReleaseFetcher = Callable[[str, str], JsonValue]


class ReleaseStatus(StrEnum):
    """How a locked release compares with the minimum release age."""

    MATURE = "mature"
    YOUNG = "young"
    UNKNOWN = "unknown"


class ConstraintBump(NamedTuple):
    """One direct constraint the bump raises.

    Attributes:
        table: Dotted TOML header of the dependency table holding the entry.
        key: The dependency key exactly as written in ``pyproject.toml``.
        old: The constraint string before the bump.
        new: The constraint string after the bump.
    """

    table: str
    key: str
    old: str
    new: str


def _default_root() -> Path:
    """Return the repository root (this script lives in ``<root>/scripts``).

    Returns:
        The repository root directory.
    """
    return Path(__file__).resolve().parent.parent


def _normalize(name: str) -> str:
    """Return the lower-case, dash-separated spelling of a package name.

    Args:
        name: A package name as written in a project or lock file.

    Returns:
        The normalized name.
    """
    return name.lower().replace("_", "-")


def _is_exact(constraint: object) -> bool:
    """Report whether a lock constraint pins a single version.

    Poetry writes an exact requirement either bare (``"3.14.1"``) or with an
    equality operator (``"==3.14.1"``). Anything carrying a range operator, and
    any structured (dict or list) requirement, is treated as flexible.

    Args:
        constraint: The raw requirement value from a lock dependency table.

    Returns:
        ``True`` when the requirement admits exactly one version.
    """
    if not isinstance(constraint, str):
        return False
    text = constraint.strip()
    if not text or "," in text or "||" in text:
        return False
    if text.startswith("=="):
        return True
    return not text.startswith(_EXACT_PREFIXES)


def direct_dependency_names(project_text: str) -> set[str]:
    """Return the normalized names of our own direct dependencies.

    Args:
        project_text: Full text of ``pyproject.toml``.

    Returns:
        Normalized (lower-case, dash-separated) direct dependency names,
        excluding the ``python`` marker entry.
    """
    data = tomllib.loads(project_text)
    poetry_table = data.get("tool", {}).get("poetry", {})
    names: set[str] = set()
    for group in (poetry_table.get("dependencies", {}), *_group_tables(poetry_table)):
        names.update(_normalize(str(name)) for name in group)
    names.discard("python")
    return names


def _group_tables(poetry_table: dict[str, object]) -> list[dict[str, object]]:
    """Return every optional dependency-group table declared for the project.

    Args:
        poetry_table: The parsed ``[tool.poetry]`` table.

    Returns:
        The ``dependencies`` table of each declared group.
    """
    groups = poetry_table.get("group")
    if not isinstance(groups, dict):
        return []
    tables: list[dict[str, object]] = []
    for group in groups.values():
        if isinstance(group, dict):
            dependencies = group.get("dependencies")
            if isinstance(dependencies, dict):
                tables.append(dependencies)
    return tables


def _has_upper_cap_or_exact(spec: object) -> bool:
    """Report whether a direct constraint pins an exact version or upper bound.

    Args:
        spec: The raw requirement value from a ``pyproject.toml`` dependency table.

    Returns:
        ``True`` when the version constraint is exact or carries an explicit
        ``<``/``<=`` upper bound that ``poetry up --latest`` would replace.
    """
    version = spec.get("version") if isinstance(spec, dict) else spec
    if not isinstance(version, str):
        return False
    return "<" in version or _is_exact(version)


def capped_direct_dependencies(project_text: str) -> list[str]:
    """Return direct dependencies declaring an explicit upper bound or exact pin.

    ``poetry up --latest`` rewrites ranged caps such as ``>=4.0,<4.1`` into an
    open caret constraint (``^4.0``), stripping intentional compatibility caps.
    Excluding those packages from the constraint bump preserves their cap while
    the lock refresh still moves compatible releases inside it.

    Args:
        project_text: Full text of ``pyproject.toml``.

    Returns:
        Sorted normalized names of direct dependencies (excluding ``python``)
        that declare an explicit upper bound or exact version pin.
    """
    data = tomllib.loads(project_text)
    poetry_table = data.get("tool", {}).get("poetry", {})
    capped: set[str] = set()
    for group in (poetry_table.get("dependencies", {}), *_group_tables(poetry_table)):
        for name, spec in group.items():
            normalized = _normalize(str(name))
            if normalized != "python" and _has_upper_cap_or_exact(spec):
                capped.add(normalized)
    return sorted(capped)


def exactly_pinned_dependencies(lock_text: str, direct_names: set[str]) -> list[str]:
    """Return our direct dependencies that some locked package pins exactly.

    Args:
        lock_text: Full text of ``poetry.lock``.
        direct_names: Normalized names of our own direct dependencies.

    Returns:
        Sorted normalized names whose floor must not be raised, because another
        package in the graph admits exactly one version of them.
    """
    data = tomllib.loads(lock_text)
    packages = data.get("package", [])
    pinned: set[str] = set()
    if not isinstance(packages, list):
        return []
    for package in packages:
        if not isinstance(package, dict):
            continue
        dependencies = package.get("dependencies")
        if not isinstance(dependencies, dict):
            continue
        for name, constraint in dependencies.items():
            normalized = _normalize(str(name))
            if normalized in direct_names and _is_exact(constraint):
                pinned.add(normalized)
    return sorted(pinned)


def locked_versions(lock_text: str) -> dict[str, str]:
    """Return the locked version of every package that comes from PyPI.

    A lock entry carrying a ``source`` table (a git, path, URL or private-index
    package) has no PyPI release to date, so it is left out.

    Args:
        lock_text: Full text of ``poetry.lock``.

    Returns:
        Normalized package name mapped to its locked version.
    """
    packages = tomllib.loads(lock_text).get("package", [])
    locked: dict[str, str] = {}
    if not isinstance(packages, list):
        return locked
    for package in packages:
        if not isinstance(package, dict) or "source" in package:
            continue
        name = package.get("name")
        version = package.get("version")
        if isinstance(name, str) and isinstance(version, str):
            locked[_normalize(name)] = version
    return locked


def fetch_release(name: str, version: str) -> JsonValue:
    """Fetch one release's metadata from the PyPI JSON API.

    Args:
        name: Normalized package name.
        version: The release version.

    Returns:
        The decoded JSON payload.
    """
    url = _PYPI_RELEASE_URL.format(
        name=urllib.parse.quote(name, safe=""),
        version=urllib.parse.quote(version, safe=""),
    )
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": _USER_AGENT},
    )
    with urllib.request.urlopen(request, timeout=_FETCH_TIMEOUT_SECONDS) as response:
        body = response.read()
    payload: JsonValue = json.loads(body.decode("utf-8"))
    return payload


def _file_upload_time(entry: JsonValue) -> datetime | None:
    """Return the upload time of one release file entry.

    Args:
        entry: One element of a PyPI release payload's ``urls`` list.

    Returns:
        The upload time, or ``None`` when the entry does not carry one.
    """
    if not isinstance(entry, dict):
        return None
    stamp = entry.get("upload_time_iso_8601")
    if not isinstance(stamp, str):
        return None
    return parse_timestamp(stamp)


def release_status(payload: JsonValue, cutoff: datetime) -> ReleaseStatus:
    """Classify a locked release against the minimum release age.

    This uses Poetry's own rule: a release is too recent when ANY of its files
    was uploaded after the cutoff. A payload that dates no file at all is
    ``UNKNOWN``, so the refresh never moves a package it cannot date.

    Args:
        payload: The release's PyPI JSON payload.
        cutoff: Latest upload time an eligible release may have.

    Returns:
        ``YOUNG``, ``MATURE`` or ``UNKNOWN``.
    """
    files = payload.get("urls") if isinstance(payload, dict) else None
    if not isinstance(files, list):
        return ReleaseStatus.UNKNOWN
    times = [stamp for stamp in map(_file_upload_time, files) if stamp is not None]
    if not times:
        return ReleaseStatus.UNKNOWN
    if any(stamp > cutoff for stamp in times):
        return ReleaseStatus.YOUNG
    return ReleaseStatus.MATURE


def _classify(fetch: ReleaseFetcher, name: str, version: str, cutoff: datetime) -> ReleaseStatus:
    """Fetch and classify one locked release, failing safe on any error.

    Args:
        fetch: Callable returning a release's PyPI JSON payload.
        name: Normalized package name.
        version: The locked version.
        cutoff: Latest upload time an eligible release may have.

    Returns:
        The release status, ``UNKNOWN`` when the metadata cannot be read.
    """
    try:
        payload = fetch(name, version)
    except (OSError, ValueError):
        return ReleaseStatus.UNKNOWN
    return release_status(payload, cutoff)


def held_packages(locked: Mapping[str, str], cutoff: datetime, fetch: ReleaseFetcher) -> list[str]:
    """Return the locked packages whose version must not move, and say why.

    Args:
        locked: Normalized package name mapped to its locked version.
        cutoff: Latest upload time an eligible release may have.
        fetch: Callable returning a release's PyPI JSON payload.

    Returns:
        Sorted names of packages locked at a release younger than the window,
        or whose release age could not be read.
    """
    with ThreadPoolExecutor(max_workers=_FETCH_WORKERS) as executor:
        statuses = dict(
            zip(
                locked,
                executor.map(
                    lambda item: _classify(fetch, item[0], item[1], cutoff), locked.items()
                ),
                strict=True,
            )
        )
    young = sorted(name for name, status in statuses.items() if status is ReleaseStatus.YOUNG)
    unknown = sorted(name for name, status in statuses.items() if status is ReleaseStatus.UNKNOWN)
    if young:
        listed = ", ".join(f"{name} {locked[name]}" for name in young)
        print(
            f"refresh-python-deps: holding releases younger than {MIN_RELEASE_AGE_DAYS} days: {listed}"
        )
    if unknown:
        print(f"refresh-python-deps: holding releases of unknown age: {', '.join(unknown)}")
    return sorted(young + unknown)


def _release_env() -> dict[str, str]:
    """Return an environment in which Poetry ignores releases younger than the window.

    Returns:
        A copy of the current environment with Poetry's minimum release age set.
    """
    return {**os.environ, _RELEASE_AGE_ENV: str(MIN_RELEASE_AGE_DAYS)}


def build_command(excluded: list[str]) -> list[str]:
    """Build the ``poetry up`` dry-run invocation for the derived exclusion set.

    Args:
        excluded: Normalized dependency names to leave at their current floor.

    Returns:
        The argument vector to execute.
    """
    command = [sys.executable, "-m", "poetry", "up", "--latest", "--dry-run", "--no-ansi"]
    for name in excluded:
        command.extend(["--exclude", name])
    return command


def lock_command(names: list[str]) -> list[str]:
    """Build the ``poetry update --lock`` invocation for the unheld packages.

    Args:
        names: Normalized names of every package the lock refresh may move.

    Returns:
        The argument vector to execute.
    """
    return [sys.executable, "-m", "poetry", "update", "--lock", "--no-ansi", *names]


def dumped_project(stdout: str, project_text: str) -> str | None:
    """Return the ``pyproject.toml`` dump that ``poetry up --dry-run`` prints last.

    The dump starts with the project file's first non-blank line, so any
    progress text printed before it is skipped.

    Args:
        stdout: Everything the dry run printed.
        project_text: Full text of the current ``pyproject.toml``.

    Returns:
        The dumped project text, or ``None`` when the dump cannot be found.
    """
    first_line = next((line.strip() for line in project_text.splitlines() if line.strip()), "")
    start = stdout.find(first_line) if first_line else -1
    if start < 0:
        return None
    return stdout[start:]


def _dependency_tables(project_text: str) -> dict[str, dict[str, object]]:
    """Map each dependency table's dotted TOML header to its entries.

    Args:
        project_text: Full text of a ``pyproject.toml``.

    Returns:
        Header such as ``tool.poetry.group.dev.dependencies`` mapped to entries.
    """
    poetry_table = tomllib.loads(project_text).get("tool", {}).get("poetry", {})
    tables: dict[str, dict[str, object]] = {}
    main_table = poetry_table.get("dependencies")
    if isinstance(main_table, dict):
        tables[_MAIN_TABLE] = main_table
    groups = poetry_table.get("group")
    for group_name, group in groups.items() if isinstance(groups, dict) else ():
        dependencies = group.get("dependencies") if isinstance(group, dict) else None
        if isinstance(dependencies, dict):
            tables[f"tool.poetry.group.{group_name}.dependencies"] = dependencies
    return tables


def _constraint_of(spec: object) -> str | None:
    """Return the version constraint of a dependency entry.

    Args:
        spec: A string constraint or an inline table with a ``version`` key.

    Returns:
        The constraint string, or ``None`` when the entry has none.
    """
    version = spec.get("version") if isinstance(spec, dict) else spec
    return version if isinstance(version, str) else None


def _release_key(constraint: str, width: int) -> tuple[int, ...] | None:
    """Return a constraint's floor as a zero-padded tuple of release numbers.

    Args:
        constraint: A constraint such as ``^0.168.1`` or ``>=6.0.5``.
        width: Number of release segments to pad the tuple to.

    Returns:
        The padded release tuple, or ``None`` when the constraint names no version.
    """
    match = _RELEASE_SEGMENT_RE.search(constraint)
    if match is None:
        return None
    parts = [int(part) for part in match.group().split(".")]
    return tuple(parts + [0] * (width - len(parts)))


def _raises_floor(old: str, new: str) -> bool:
    """Report whether a bumped constraint raises the floor of the old one.

    Args:
        old: The constraint before the bump.
        new: The constraint the dry run proposes.

    Returns:
        ``True`` only when the new floor is strictly higher. An equal or lower
        floor, or an unreadable one, is never applied.
    """
    width = max(old.count("."), new.count(".")) + 1
    old_key = _release_key(old, width)
    new_key = _release_key(new, width)
    if old_key is None or new_key is None:
        return False
    return new_key > old_key


def bumped_constraints(project_text: str, dump_text: str) -> list[ConstraintBump]:
    """Return every direct constraint the dumped project raises.

    Args:
        project_text: Full text of the current ``pyproject.toml``.
        dump_text: The project text the dry run printed.

    Returns:
        One ``ConstraintBump`` per raised constraint, in file order.
    """
    try:
        dumped_tables = _dependency_tables(dump_text)
    except tomllib.TOMLDecodeError:
        return []
    bumps: list[ConstraintBump] = []
    for table, entries in _dependency_tables(project_text).items():
        dumped_entries = dumped_tables.get(table, {})
        for key, spec in entries.items():
            old = _constraint_of(spec)
            new = _constraint_of(dumped_entries.get(key))
            if old is not None and new is not None and _raises_floor(old, new):
                bumps.append(ConstraintBump(table, key, old, new))
    return bumps


def _entry_key(line: str) -> str | None:
    """Return the key a ``key = value`` line assigns.

    Args:
        line: One line of ``pyproject.toml``.

    Returns:
        The unquoted key, or ``None`` when the line assigns nothing.
    """
    head, separator, _ = line.partition("=")
    if not separator:
        return None
    return head.strip().strip("\"'")


def _apply_bump(lines: list[str], bump: ConstraintBump) -> bool:
    """Rewrite one constraint on its own line, inside its own table.

    Args:
        lines: The project file's lines, with their original line endings.
        bump: The constraint to raise.

    Returns:
        ``True`` when the line was found and rewritten.
    """
    table: str | None = None
    needle = f'"{bump.old}"'
    for index, line in enumerate(lines):
        header = _TABLE_HEADER_RE.match(line.rstrip("\r\n"))
        if header is not None:
            table = header.group("name").strip()
        elif table == bump.table and _entry_key(line) == bump.key and needle in line:
            lines[index] = line.replace(needle, f'"{bump.new}"', 1)
            return True
    return False


def apply_bumps(project_text: str, bumps: list[ConstraintBump]) -> str:
    """Apply raised constraints to the project text, keeping every other byte.

    Args:
        project_text: Full text of the current ``pyproject.toml``.
        bumps: The constraints to raise.

    Returns:
        The updated project text, with its original line endings.
    """
    lines = project_text.splitlines(keepends=True)
    for bump in bumps:
        if _apply_bump(lines, bump):
            print(f"refresh-python-deps: {bump.key} {bump.old} -> {bump.new}")
        else:
            print(f"refresh-python-deps: could not rewrite {bump.key}; left at {bump.old}")
    return "".join(lines)


def bump_constraints(root: Path, project_text: str, excluded: list[str]) -> str:
    """Raise direct constraints to the newest releases old enough to adopt.

    The bump is advisory: a failed dry run leaves the project text unchanged.

    Args:
        root: Repository root to run Poetry in.
        project_text: Full text of the current ``pyproject.toml``.
        excluded: Normalized dependency names to leave at their current floor.

    Returns:
        The project text with every raised constraint applied.
    """
    if excluded:
        print(f"refresh-python-deps: holding constraints: {', '.join(excluded)}")
    completed = subprocess.run(
        build_command(excluded),
        cwd=root,
        check=False,
        capture_output=True,
        text=True,
        encoding="utf-8",
        env=_release_env(),
    )
    if completed.returncode != 0:
        print(f"refresh-python-deps: constraint bump reported {completed.returncode}")
        print(completed.stderr)
        return project_text
    dump = dumped_project(completed.stdout, project_text)
    if dump is None:
        print("refresh-python-deps: the constraint bump printed no project; nothing bumped")
        return project_text
    return apply_bumps(project_text, bumped_constraints(project_text, dump))


def _bump_exclusions(project_text: str, lock_text: str, held: list[str]) -> list[str]:
    """Return the direct dependencies the constraint bump must leave alone.

    Args:
        project_text: Full text of ``pyproject.toml``.
        lock_text: Full text of ``poetry.lock``.
        held: Packages whose locked version must not move.

    Returns:
        Sorted names that are pinned upstream, capped, or held.
    """
    direct = direct_dependency_names(project_text)
    pinned = set(exactly_pinned_dependencies(lock_text, direct))
    return sorted(pinned | set(capped_direct_dependencies(project_text)) | (set(held) & direct))


def refresh_lock(root: Path, names: list[str]) -> bool:
    """Refresh the lock for the given packages, ignoring releases that are too young.

    Args:
        root: Repository root to run Poetry in.
        names: Normalized names of every package the lock refresh may move.

    Returns:
        ``True`` when Poetry refreshed the lock.
    """
    completed = subprocess.run(lock_command(names), cwd=root, check=False, env=_release_env())
    return completed.returncode == 0


def refresh(root: Path) -> int:
    """Bump constraints and refresh the lock in ``root``.

    Args:
        root: Repository root holding ``pyproject.toml`` and ``poetry.lock``.

    Returns:
        ``0`` on success, ``1`` when the lock refresh failed and both files
        were restored.
    """
    project_path = root / _PROJECT_FILE_NAME
    lock_path = root / _LOCKFILE_NAME
    project_bytes = project_path.read_bytes()
    lock_bytes = lock_path.read_bytes()
    project_text = project_bytes.decode("utf-8")
    lock_text = lock_bytes.decode("utf-8")
    locked = locked_versions(lock_text)
    held = held_packages(locked, release_cutoff(), fetch_release)
    names = sorted(name for name in locked if name not in held)
    if not names:
        print("refresh-python-deps: no locked package may move; nothing to refresh")
        return 0
    bumped = bump_constraints(root, project_text, _bump_exclusions(project_text, lock_text, held))
    if bumped != project_text:
        project_path.write_bytes(bumped.encode("utf-8"))
    if refresh_lock(root, names):
        return 0
    project_path.write_bytes(project_bytes)
    lock_path.write_bytes(lock_bytes)
    print("refresh-python-deps: lock refresh failed; restored pyproject.toml and poetry.lock")
    return 1


def main() -> int:
    """Refresh Python dependencies, honoring upstream pins, caps and release age.

    Returns:
        Process exit status: ``0`` on success or when there is nothing to
        refresh, ``1`` when the lock refresh failed.
    """
    root = _default_root()
    if not (root / _LOCKFILE_NAME).is_file() or not (root / _PROJECT_FILE_NAME).is_file():
        print("refresh-python-deps: no lock or project file; nothing to refresh")
        return 0
    return refresh(root)


if __name__ == "__main__":
    raise SystemExit(main())
