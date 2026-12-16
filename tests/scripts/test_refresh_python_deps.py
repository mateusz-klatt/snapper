"""Tests for the dependency-graph-derived, release-age-aware Python refresh.

The script names no library. It finds which of our direct dependencies another
package pins exactly and holds only those back. These tests pin that
derivation, including the real case that motivated it (ccxt pinning aiohttp),
and how every constraint form Poetry can write is classified, so a range is
never mistaken for an exact pin and silently frozen.

They also pin the minimum release age:

- Both Poetry calls carry ``POETRY_SOLVER_MIN_RELEASE_AGE``.
- A young newest release falls back to the newest mature one, so nothing freezes.
- Only a package whose LOCKED version is itself young is held.
- A second run in a row changes nothing.

``_FakePoetry`` honors the variable the way Poetry does, so a refresh that
forgot to set it would adopt the young releases and fail.
"""

import re
import subprocess
import tomllib
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Final
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from scripts.refresh_python_deps import ConstraintBump
from scripts.refresh_python_deps import ReleaseStatus
from scripts.refresh_python_deps import _classify
from scripts.refresh_python_deps import _default_root
from scripts.refresh_python_deps import _keeps_held_rows
from scripts.refresh_python_deps import _raises_floor
from scripts.refresh_python_deps import apply_bumps
from scripts.refresh_python_deps import build_command
from scripts.refresh_python_deps import bumped_constraints
from scripts.refresh_python_deps import capped_direct_dependencies
from scripts.refresh_python_deps import direct_dependency_names
from scripts.refresh_python_deps import dumped_project
from scripts.refresh_python_deps import exactly_pinned_dependencies
from scripts.refresh_python_deps import fetch_release
from scripts.refresh_python_deps import held_lock_rows
from scripts.refresh_python_deps import held_packages
from scripts.refresh_python_deps import lock_command
from scripts.refresh_python_deps import locked_versions
from scripts.refresh_python_deps import main
from scripts.refresh_python_deps import refresh
from scripts.refresh_python_deps import release_status
from scripts.release_age import MIN_RELEASE_AGE_DAYS
from snapper.core.json_types import JsonValue

_PROJECT: Final = """
[tool.poetry.dependencies]
python = "^3.14"
aiohttp = "^3.14.1"
ccxt = "^4.5.67"
loguru = "^0.7.0"

[tool.poetry.group.dev.dependencies]
pytest = "^9.0.0"
"""

_LOCK: Final = """
[[package]]
name = "ccxt"
version = "4.5.67"

[package.dependencies]
aiohttp = "3.14.1"
certifi = ">=2018.1.18"

[[package]]
name = "loguru"
version = "0.7.0"
"""

_NOW: Final = datetime(2026, 12, 15, 21, 0, tzinfo=UTC)
_CUTOFF: Final = _NOW - timedelta(days=MIN_RELEASE_AGE_DAYS)


def _age(days: float) -> datetime:
    """Return the instant ``days`` before the fixed test clock.

    Args:
        days: How long before the test clock the release was uploaded.

    Returns:
        The upload instant.
    """
    return _NOW - timedelta(days=days)


_INDEX: Final[dict[str, dict[str, datetime]]] = {
    "loguru": {"0.7.0": _age(100), "0.7.3": _age(10), "0.8.0": _age(0.2)},
    "tqdm": {"4.70.1": _age(5), "4.70.2": _age(0.1)},
    "requests": {"2.32.0": _age(30)},
}

_FLOW_PROJECT: Final = (
    "[build-system]\n"
    'requires = ["poetry-core"]\n'
    "\n"
    "[tool.poetry.dependencies]\n"
    'python = "^3.14"\n'
    'loguru = "^0.7.0"\n'
    'requests = "^2.32.0"\n'
    "\n"
    "[tool.poetry.group.dev.dependencies]\n"
    'tqdm = "^4.70.2"\n'
)

_FLOW_LOCKED: Final = {"loguru": "0.7.0", "requests": "2.32.0", "tqdm": "4.70.2"}


def _version_tuple(version: str) -> tuple[int, ...]:
    """Return a dotted version as a tuple of integers.

    Args:
        version: A version such as ``0.7.3``.

    Returns:
        The release numbers.
    """
    return tuple(int(part) for part in version.split("."))


def _lock_text(versions: Mapping[str, str]) -> str:
    """Render a minimal ``poetry.lock`` for the given versions.

    Args:
        versions: Package name mapped to its locked version.

    Returns:
        The lock text, with packages in name order.
    """
    return "".join(
        f'[[package]]\nname = "{name}"\nversion = "{version}"\n\n'
        for name, version in sorted(versions.items())
    )


def _index_fetch(name: str, version: str) -> JsonValue:
    """Return a PyPI-shaped release payload from the fake index.

    Args:
        name: Package name.
        version: Release version.

    Returns:
        A payload with one file uploaded at the indexed time.
    """
    return {"urls": [{"upload_time_iso_8601": _INDEX[name][version].isoformat()}]}


def _mature_fetch(name: str, version: str) -> JsonValue:
    """Return a payload for a release uploaded long before any cutoff.

    Args:
        name: Package name.
        version: Release version.

    Returns:
        A payload with one file uploaded on 2026-01-01.
    """
    return {"urls": [{"upload_time_iso_8601": "2026-01-01T00:00:00Z"}]}


def _completed(
    returncode: int, stdout: str = "", stderr: str = ""
) -> subprocess.CompletedProcess[str]:
    """Build a finished subprocess result.

    Args:
        returncode: The exit status.
        stdout: Captured standard output.
        stderr: Captured standard error.

    Returns:
        The completed process.
    """
    return subprocess.CompletedProcess([], returncode, stdout=stdout, stderr=stderr)


class _FakePoetry:
    """Stand in for the two Poetry calls, honoring the release-age variable as Poetry does.

    ``poetry up --latest --dry-run`` prints the project with every non-excluded
    caret floor raised to the newest version released before the cutoff.
    ``poetry update --lock`` moves each named package to the newest version
    released before the cutoff and leaves every other package where it is.
    Without ``POETRY_SOLVER_MIN_RELEASE_AGE`` every release counts.
    """

    def __init__(
        self,
        root: Path,
        lock_returncode: int = 0,
        reject: str | None = None,
        drag: str | None = None,
    ) -> None:
        """Remember the project root and how the lock call should end.

        Args:
            root: Directory holding the fake project and lock.
            lock_returncode: Exit status the ``poetry update`` call returns.
            reject: Project text that makes the lock solve fail, standing in
                for a bumped constraint another package cannot accept.
            drag: Package the solver moves to its newest release, of any age,
                even when it was not named, as a bumped parent can force.
        """
        self.root = root
        self.lock_returncode = lock_returncode
        self.reject = reject
        self.drag = drag
        self.bumps: list[list[str]] = []
        self.excluded: list[set[str]] = []
        self.updated: list[list[str]] = []

    def _eligible(self, name: str, env: Mapping[str, str]) -> str:
        """Return the newest indexed version the release-age variable admits.

        Args:
            name: Package name.
            env: Environment the call ran with.

        Returns:
            The newest eligible version.
        """
        cutoff = _NOW - timedelta(days=int(env.get("POETRY_SOLVER_MIN_RELEASE_AGE", "0")))
        eligible = [version for version, uploaded in _INDEX[name].items() if uploaded <= cutoff]
        return max(eligible, key=_version_tuple)

    def __call__(self, command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        """Dispatch one Poetry invocation.

        Args:
            command: The argument vector.
            **kwargs: Keyword arguments given to ``subprocess.run``.

        Returns:
            The fake result.
        """
        env = kwargs.get("env")
        environment: Mapping[str, str] = env if isinstance(env, dict) else {}
        if "up" in command:
            return self._up(command, environment)
        return self._update(command, environment)

    def _up(self, command: list[str], env: Mapping[str, str]) -> subprocess.CompletedProcess[str]:
        """Emulate ``poetry up --latest --dry-run``.

        Args:
            command: The argument vector.
            env: Environment the call ran with.

        Returns:
            A result whose stdout is the bumped project.
        """
        excluded = {command[index + 1] for index, arg in enumerate(command) if arg == "--exclude"}
        text = (self.root / "pyproject.toml").read_bytes().decode("utf-8").replace("\r\n", "\n")
        changed: list[str] = []
        for name in sorted(_INDEX):
            match = re.search(rf'^{name} = "\^(?P<floor>[^"]+)"', text, re.MULTILINE)
            if name in excluded or match is None:
                continue
            newest = self._eligible(name, env)
            if _version_tuple(newest) > _version_tuple(match.group("floor")):
                text = text.replace(match.group(0), f'{name} = "^{newest}"')
                changed.append(name)
        self.bumps.append(changed)
        self.excluded.append(excluded)
        return _completed(0, stdout=text)

    def _update(
        self, command: list[str], env: Mapping[str, str]
    ) -> subprocess.CompletedProcess[str]:
        """Emulate ``poetry update --lock <names>``.

        Args:
            command: The argument vector.
            env: Environment the call ran with.

        Returns:
            A result with the configured exit status.
        """
        names = command[command.index("--no-ansi") + 1 :]
        self.updated.append(names)
        project = (self.root / "pyproject.toml").read_bytes().decode("utf-8")
        if self.reject is not None and self.reject in project:
            return _completed(1, stderr="version solving failed")
        lock_path = self.root / "poetry.lock"
        packages = tomllib.loads(lock_path.read_bytes().decode("utf-8"))["package"]
        locked = {package["name"]: package["version"] for package in packages}
        refreshed = {
            name: self._eligible(name, env) if name in names else version
            for name, version in locked.items()
        }
        if self.drag is not None:
            refreshed[self.drag] = max(_INDEX[self.drag], key=_version_tuple)
        lock_path.write_bytes(_lock_text(refreshed).encode("utf-8"))
        return _completed(self.lock_returncode)


def _seed_flow(root: Path, newline: str = "\n") -> None:
    """Write the release-age scenario's project and lock.

    Args:
        root: Directory to write into.
        newline: Line ending to write the project file with.
    """
    (root / "pyproject.toml").write_bytes(_FLOW_PROJECT.replace("\n", newline).encode("utf-8"))
    (root / "poetry.lock").write_bytes(_lock_text(_FLOW_LOCKED).encode("utf-8"))


def _run_flow(root: Path, fake: _FakePoetry) -> int:
    """Run the refresh against the fake index, clock and Poetry.

    Args:
        root: Directory holding the project and lock.
        fake: The Poetry stand-in.

    Returns:
        The refresh exit status.
    """
    with (
        patch("scripts.refresh_python_deps.release_cutoff", return_value=_CUTOFF),
        patch("scripts.refresh_python_deps.fetch_release", _index_fetch),
        patch("scripts.refresh_python_deps.subprocess.run", fake),
    ):
        return refresh(root)


class TestDirectDependencyNames:
    """Cover reading our own declared dependencies."""

    def test_collects_main_and_group_dependencies(self) -> None:
        """Both the main table and optional groups contribute names."""
        assert direct_dependency_names(_PROJECT) == {"aiohttp", "ccxt", "loguru", "pytest"}

    def test_python_marker_is_not_a_dependency(self) -> None:
        """The interpreter constraint is never a package to bump."""
        assert "python" not in direct_dependency_names(_PROJECT)

    def test_missing_tables_yield_no_names(self) -> None:
        """A project without dependency tables produces an empty set."""
        assert direct_dependency_names("[tool.poetry]\nname = 'x'\n") == set()

    def test_malformed_group_entries_are_skipped(self) -> None:
        """A group that is not a table cannot contribute names."""
        text = _PROJECT + '\n[tool.poetry.group]\nbroken = "not-a-table"\n'
        assert "broken" not in direct_dependency_names(text)


class TestExactlyPinnedDependencies:
    """Cover the derivation that decides what must not be bumped."""

    def test_detects_the_real_ccxt_aiohttp_pin(self) -> None:
        """A package pinning one of our direct deps exactly holds only that one back.

        This is the shape that broke `make py-refresh`: raising aiohttp's floor
        past ccxt's exact requirement made the solver unsatisfiable.
        """
        direct = direct_dependency_names(_PROJECT)
        assert exactly_pinned_dependencies(_LOCK, direct) == ["aiohttp"]

    def test_range_constraints_are_not_treated_as_pins(self) -> None:
        """A ranged requirement stays bumpable; only exact ones are held."""
        direct = {"certifi"}
        assert exactly_pinned_dependencies(_LOCK, direct) == []

    def test_transitive_only_packages_are_ignored(self) -> None:
        """A pinned package we do not declare directly is not our concern."""
        assert exactly_pinned_dependencies(_LOCK, set()) == []

    def test_equality_operator_counts_as_exact(self) -> None:
        """Poetry's ``==`` spelling is recognised alongside the bare form."""
        lock = '[[package]]\nname = "a"\n\n[package.dependencies]\nb = "==1.0"\n'
        assert exactly_pinned_dependencies(lock, {"b"}) == ["b"]

    @pytest.mark.parametrize(
        "constraint",
        [
            pytest.param(">=1.0", id="lower_bound"),
            pytest.param("^1.0", id="caret"),
            pytest.param("~1.0", id="tilde"),
            pytest.param("*", id="wildcard"),
            pytest.param(">=1.0,<2.0", id="range"),
            pytest.param("", id="empty"),
        ],
    )
    def test_flexible_constraints_are_never_held(self, constraint: str) -> None:
        """Every non-exact spelling stays eligible for a bump."""
        lock = f'[[package]]\nname = "a"\n\n[package.dependencies]\nb = "{constraint}"\n'
        assert exactly_pinned_dependencies(lock, {"b"}) == []

    def test_structured_requirements_are_not_pins(self) -> None:
        """A table or list requirement carries markers and is left bumpable."""
        lock = (
            '[[package]]\nname = "a"\n\n[package.dependencies]\n'
            'b = {version = "1.0", markers = "sys_platform == \'linux\'"}\n'
        )
        assert exactly_pinned_dependencies(lock, {"b"}) == []

    def test_name_normalization_matches_across_spellings(self) -> None:
        """Underscore and case differences still resolve to the same package."""
        lock = '[[package]]\nname = "a"\n\n[package.dependencies]\nMy_Pkg = "1.0"\n'
        assert exactly_pinned_dependencies(lock, {"my-pkg"}) == ["my-pkg"]

    def test_packages_without_dependency_tables_are_skipped(self) -> None:
        """A lock entry with no dependencies contributes nothing."""
        assert exactly_pinned_dependencies('[[package]]\nname = "solo"\n', {"solo"}) == []

    def test_malformed_package_list_yields_nothing(self) -> None:
        """A lock whose package entry is not a table cannot pin anything."""
        assert exactly_pinned_dependencies('package = "not-a-list"\n', {"b"}) == []


class TestCappedDirectDependencies:
    """Cover direct constraints in ``pyproject.toml`` that carry upper caps or exact pins."""

    def test_detects_upper_bound_and_exact_direct_constraints(self) -> None:
        """Upper-bounded and exact direct pins are held while open ranges stay bumpable.

        Given: A ``pyproject.toml`` containing ranged upper caps, exact pins,
            inline-table constraints, open ranges, and a capped ``python`` entry.
        When: Extracting capped direct dependencies.
        Then: Only non-python packages with ``<``/``<=`` upper bounds or exact
            pins are returned, normalized and sorted.
        """
        project = """
[tool.poetry.dependencies]
python = ">=3.14,<3.15"
aioapns = ">=4.0,<4.1"
httpx = {extras = ["http2"], version = "^0.29.0"}
PyYAML = ">=6.0.4"
My_Capped_Extra = {extras = ["tls"], version = ">=1.0,<=1.2"}
exact_bare = "2.0.0"
exact_eq = "==3.0.0"
local_pkg = {path = "../local"}
multi_spec = [{version = "^1.0", markers = "sys_platform == 'linux'"}]

[tool.poetry.group.dev.dependencies]
playwright = "~1.65.2"
dev_cap = "<2.0"
"""
        assert capped_direct_dependencies(project) == [
            "aioapns",
            "dev-cap",
            "exact-bare",
            "exact-eq",
            "my-capped-extra",
        ]

    def test_missing_tables_yield_no_capped_dependencies(self) -> None:
        """A project without dependency tables reports no capped dependencies.

        Given: A ``pyproject.toml`` declaring no dependency tables.
        When: Extracting capped direct dependencies.
        Then: An empty list is returned.
        """
        assert capped_direct_dependencies("[tool.poetry]\nname = 'x'\n") == []


class TestBuildCommand:
    """Cover the constructed Poetry invocations."""

    def test_exclusions_become_repeated_flags(self) -> None:
        """Each held package contributes its own ``--exclude`` pair."""
        command = build_command(["aiohttp", "urllib3"])
        assert command[-4:] == ["--exclude", "aiohttp", "--exclude", "urllib3"]
        assert "--latest" in command

    def test_no_exclusions_bumps_everything(self) -> None:
        """With nothing pinned upstream the bump runs unrestricted."""
        assert "--exclude" not in build_command([])

    def test_bump_is_a_dry_run(self) -> None:
        """The plugin only prints the bumped project and never locks by itself.

        Given: Any exclusion set,
        When: Building the bump command,
        Then: It asks for a dry run without ANSI codes, so the script decides
            what is written and the plugin's own full re-lock never runs.
        """
        assert build_command([])[3:] == ["up", "--latest", "--dry-run", "--no-ansi"]

    def test_lock_command_names_every_unheld_package(self) -> None:
        """The lock refresh is a partial update over exactly the given packages.

        Given: Two packages that may move,
        When: Building the lock command,
        Then: It is ``poetry update --lock --no-ansi`` followed by those names.
        """
        command = lock_command(["loguru", "requests"])
        assert command[1:] == [
            "-m",
            "poetry",
            "update",
            "--lock",
            "--no-ansi",
            "loguru",
            "requests",
        ]


class TestLockedVersions:
    """Cover reading the locked PyPI versions."""

    def test_reads_names_and_versions(self) -> None:
        """Every PyPI lock entry contributes its normalized name and version.

        Given: A lock with two packages, one spelled with an underscore,
        When: Reading the locked versions,
        Then: Both are returned under normalized names.
        """
        lock = '[[package]]\nname = "My_Pkg"\nversion = "1.0"\n\n[[package]]\nname = "b"\nversion = "2.0"\n'
        assert locked_versions(lock) == {"my-pkg": ["1.0"], "b": ["2.0"]}

    def test_skips_entries_from_other_sources(self) -> None:
        """A git, path or private-index package has no PyPI release to date.

        Given: A lock entry carrying a ``source`` table,
        When: Reading the locked versions,
        Then: That entry is left out.
        """
        lock = '[[package]]\nname = "local"\nversion = "1.0"\n\n[package.source]\ntype = "directory"\nurl = "x"\n'
        assert locked_versions(lock) == {}

    def test_skips_malformed_entries(self) -> None:
        """Entries that are not tables or lack a version are skipped.

        Given: A lock whose entries are a bare value and a nameless table,
        When: Reading the locked versions,
        Then: Nothing is returned, and a non-list package key yields nothing too.
        """
        assert locked_versions('package = ["x"]\n') == {}
        assert locked_versions('[[package]]\nname = "solo"\n') == {}
        assert locked_versions('package = "not-a-list"\n') == {}


class TestReleaseStatus:
    """Cover classifying a locked release against the minimum age."""

    def test_old_release_is_mature(self) -> None:
        """A release whose files all predate the cutoff is mature.

        Given: A payload with two files uploaded before the cutoff,
        When: Classifying it,
        Then: It is MATURE.
        """
        payload: JsonValue = {
            "urls": [
                {"upload_time_iso_8601": _age(5).isoformat()},
                {"upload_time_iso_8601": _age(4).isoformat()},
            ]
        }
        assert release_status(payload, _CUTOFF) is ReleaseStatus.MATURE

    def test_any_late_file_makes_the_release_young(self) -> None:
        """Poetry's rule: a single file uploaded after the cutoff makes the release young.

        Given: A payload with one old file and one file uploaded an hour ago,
        When: Classifying it,
        Then: It is YOUNG.
        """
        payload: JsonValue = {
            "urls": [
                {"upload_time_iso_8601": _age(5).isoformat()},
                {"upload_time_iso_8601": _age(0.04).isoformat()},
            ]
        }
        assert release_status(payload, _CUTOFF) is ReleaseStatus.YOUNG

    @pytest.mark.parametrize(
        "payload",
        [
            pytest.param(["not", "a", "dict"], id="not_a_dict"),
            pytest.param({"urls": "not-a-list"}, id="urls_not_a_list"),
            pytest.param({"urls": []}, id="no_files"),
            pytest.param({"urls": ["not-a-dict", {"size": 1}]}, id="no_timestamps"),
            pytest.param({"urls": [{"upload_time_iso_8601": "yesterday"}]}, id="bad_timestamp"),
        ],
    )
    def test_undatable_release_is_unknown(self, payload: JsonValue) -> None:
        """A payload that dates no file is UNKNOWN, so the package is held.

        Given: A malformed or undated payload,
        When: Classifying it,
        Then: It is UNKNOWN.
        """
        assert release_status(payload, _CUTOFF) is ReleaseStatus.UNKNOWN

    @pytest.mark.parametrize(
        "error",
        [
            pytest.param(OSError("network down"), id="network"),
            pytest.param(ValueError("bad json"), id="decode"),
        ],
    )
    def test_fetch_errors_fail_safe(self, error: Exception) -> None:
        """A failed fetch or decode holds the package instead of moving it.

        Given: A fetcher that raises,
        When: Classifying the release,
        Then: It is UNKNOWN.
        """
        fetch = MagicMock(side_effect=error)
        assert _classify(fetch, "pkg", "1.0", _CUTOFF) is ReleaseStatus.UNKNOWN


class TestHeldPackages:
    """Cover the parallel age check over the whole lock."""

    def test_holds_young_and_unknown_and_reports_them(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Young and undatable locked releases are held; mature ones are not.

        Given: One young, one mature and one undatable locked release,
        When: Computing the held packages,
        Then: The young and unknown ones are held, and both reasons are printed.
        """

        def fetch(name: str, version: str) -> JsonValue:
            """Return a payload per package.

            Args:
                name: Package name.
                version: Release version.

            Returns:
                A young, mature or undated payload.
            """
            if name == "broken":
                return {"urls": []}
            return _index_fetch(name, version)

        locked = {"tqdm": ["4.70.2"], "requests": ["2.32.0"], "broken": ["1.0"]}
        assert held_packages(locked, _CUTOFF, fetch) == ["broken", "tqdm"]
        out = capsys.readouterr().out
        assert f"younger than {MIN_RELEASE_AGE_DAYS} days: tqdm 4.70.2" in out
        assert "unknown age: broken" in out

    def test_nothing_held_prints_nothing(self, capsys: pytest.CaptureFixture[str]) -> None:
        """A lock of mature releases holds nothing and stays quiet.

        Given: Only mature locked releases,
        When: Computing the held packages,
        Then: Nothing is held and nothing is printed.
        """
        assert held_packages({"requests": ["2.32.0"]}, _CUTOFF, _index_fetch) == []
        assert capsys.readouterr().out == ""


class TestFetchRelease:
    """Cover the PyPI request itself."""

    def test_requests_the_release_json(self) -> None:
        """The release is read from PyPI's per-version JSON endpoint.

        Given: A stubbed ``urlopen`` returning a JSON body,
        When: Fetching a release,
        Then: The per-version URL is requested with a timeout and a generic
            User-Agent, and the decoded payload is returned.
        """
        response = MagicMock()
        response.__enter__.return_value.read.return_value = b'{"urls": []}'
        with patch(
            "scripts.refresh_python_deps.urllib.request.urlopen", return_value=response
        ) as urlopen:
            assert fetch_release("types-pyyaml", "6.0.12.20261215") == {"urls": []}
        request = urlopen.call_args.args[0]
        assert request.full_url == "https://pypi.org/pypi/types-pyyaml/6.0.12.20261215/json"
        assert request.get_header("User-agent") == "snapper-refresh-python-deps"
        assert urlopen.call_args.kwargs == {"timeout": 30}


class TestDumpedProject:
    """Cover locating the project dump in the dry run's output."""

    def test_skips_text_printed_before_the_dump(self) -> None:
        """Progress text before the dump is ignored.

        Given: Output with a progress line followed by the project,
        When: Locating the dump,
        Then: The dump starts at the project's first line.
        """
        project = "[build-system]\nrequires = []\n"
        assert dumped_project("No new version for 'x'\n" + project, "\n" + project) == project

    def test_missing_dump_is_none(self) -> None:
        """Output that does not contain the project yields no dump.

        Given: Output without the project's first line, or an empty project,
        When: Locating the dump,
        Then: None is returned.
        """
        assert dumped_project("nothing here", "[build-system]\n") is None
        assert dumped_project("[build-system]", "  \n") is None


class TestBumpedConstraints:
    """Cover which dumped constraints are applied, and how."""

    _BASE: Final = (
        "[tool.poetry.dependencies]\n"
        'python = "^3.14"\n'
        'uvicorn = {extras = ["standard"], version = "^0.57.0"}\n'
        'fastapi = "^0.168.1"\n'
        'shared = "^1.0.0"\n'
        "\n"
        "[tool.poetry.group.dev.dependencies]\n"
        'shared = "^1.0.0"\n'
        'playwright = "~1.66"\n'
        'anything = "*"\n'
    )

    def test_raised_floors_in_both_forms_are_applied(self) -> None:
        """String and inline-table constraints are both rewritten in place.

        Given: A dump raising uvicorn's table form and playwright's tilde form,
        When: Computing and applying the bumps,
        Then: Exactly those two lines change, keeping their operators.
        """
        dump = self._BASE.replace('"^0.57.0"', '"^0.58.0"').replace('"~1.66"', '"~1.66.1"')
        bumps = bumped_constraints(self._BASE, dump)
        assert [(bump.key, bump.new) for bump in bumps] == [
            ("uvicorn", "^0.58.0"),
            ("playwright", "~1.66.1"),
        ]
        assert apply_bumps(self._BASE, bumps) == dump

    def test_equal_lower_and_unreadable_floors_are_not_applied(self) -> None:
        """A dump never lowers a floor, repeats one, or applies an unreadable one.

        Given: A dump lowering fastapi, repeating python, and rewriting a wildcard,
        When: Computing the bumps,
        Then: None of them is applied.
        """
        dump = self._BASE.replace('"^0.168.1"', '"^0.168.0"').replace('"*"', '"^2.0"')
        assert bumped_constraints(self._BASE, dump) == []

    def test_only_the_named_table_is_rewritten(self) -> None:
        """A key present in two tables changes only in the table the bump names.

        Given: ``shared`` in the main table and the dev group, raised only in dev,
        When: Applying the bumps,
        Then: The main table's line keeps its old constraint.
        """
        dev_header = "[tool.poetry.group.dev.dependencies]\n"
        head, tail = self._BASE.split(dev_header)
        dump = head + dev_header + tail.replace('shared = "^1.0.0"', 'shared = "^1.2.0"')
        bumps = bumped_constraints(self._BASE, dump)
        assert bumps == [
            ConstraintBump("tool.poetry.group.dev.dependencies", "shared", "^1.0.0", "^1.2.0")
        ]
        result = apply_bumps(self._BASE, bumps)
        assert result.startswith(head)
        assert 'shared = "^1.2.0"' in result.split(dev_header)[1]

    def test_invalid_dump_applies_nothing(self) -> None:
        """A dump that is not valid TOML is ignored.

        Given: Garbage after the project's first line,
        When: Computing the bumps,
        Then: Nothing is applied.
        """
        assert (
            bumped_constraints(self._BASE, "[tool.poetry.dependencies]\nthis = is = not toml\n")
            == []
        )

    def test_unrewritable_line_is_reported_and_left(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A constraint the text edit cannot find is reported and left alone.

        Given: A bump for a key written with single quotes,
        When: Applying it,
        Then: The text is unchanged and the miss is printed.
        """
        text = "[tool.poetry.dependencies]\n\nsingle = '^1.0'\n"
        bump = ConstraintBump("tool.poetry.dependencies", "single", "^1.0", "^1.1")
        assert apply_bumps(text, [bump]) == text
        assert "could not rewrite single" in capsys.readouterr().out

    def test_array_tables_end_the_dependency_table(self) -> None:
        """A ``[[...]]`` header after the dependencies ends that table.

        Given: A source table whose ``name`` key follows the dependencies,
        When: Applying a bump for a dependency named ``name``,
        Then: Only the dependency line is rewritten, never the source entry.
        """
        text = (
            '[tool.poetry.dependencies]\nname = "^1.0"\n\n[[tool.poetry.source]]\nname = "^1.0"\n'
        )
        bump = ConstraintBump("tool.poetry.dependencies", "name", "^1.0", "^1.1")
        assert apply_bumps(text, [bump]) == text.replace('name = "^1.0"', 'name = "^1.1"', 1)

    def test_groups_without_dependency_tables_are_skipped(self) -> None:
        """Groups that are not tables, or carry no dependencies, contribute nothing.

        Given: A project with a non-table group and an empty group,
        When: Computing the bumps against an identical dump,
        Then: Nothing is applied and nothing fails.
        """
        text = '[tool.poetry.group]\nbroken = "x"\n\n[tool.poetry.group.empty]\noptional = true\n'
        assert bumped_constraints(text, text) == []

    def test_padding_compares_short_and_long_versions(self) -> None:
        """Floors with different segment counts compare numerically.

        Given: A two-segment floor and a three-segment proposal,
        When: Comparing them,
        Then: ``1.66.1`` raises ``1.66`` and ``1.66.0`` does not.
        """
        assert _raises_floor("~1.66", "~1.66.1") is True
        assert _raises_floor("~1.66", "~1.66.0") is False


class TestRefreshFlow:
    """Cover the whole refresh against a fake index that has young releases."""

    def test_young_newest_release_falls_back_to_the_newest_mature_one(self, tmp_path: Path) -> None:
        """A package never freezes because its newest release is too young.

        Given: loguru locked at 0.7.0, with 0.7.3 ten days old and 0.8.0 five hours old,
        When: Refreshing,
        Then: Both the constraint and the lock move to 0.7.3, not 0.8.0 and not 0.7.0.
        """
        _seed_flow(tmp_path)
        assert _run_flow(tmp_path, _FakePoetry(tmp_path)) == 0
        assert 'loguru = "^0.7.3"' in (tmp_path / "pyproject.toml").read_text(encoding="utf-8")
        assert locked_versions((tmp_path / "poetry.lock").read_text(encoding="utf-8"))[
            "loguru"
        ] == ["0.7.3"]

    def test_only_a_young_locked_version_is_held(self, tmp_path: Path) -> None:
        """Holding applies only to a package whose locked version is itself young.

        Given: tqdm locked at 4.70.2, uploaded hours ago, and mature loguru and requests,
        When: Refreshing,
        Then: tqdm is excluded from the bump and left out of the lock refresh,
            while loguru and requests are both refreshed.
        """
        _seed_flow(tmp_path)
        fake = _FakePoetry(tmp_path)
        assert _run_flow(tmp_path, fake) == 0
        assert "tqdm" in fake.excluded[0]
        assert fake.updated == [["loguru", "requests"]]
        assert locked_versions((tmp_path / "poetry.lock").read_text(encoding="utf-8"))["tqdm"] == [
            "4.70.2"
        ]
        assert 'tqdm = "^4.70.2"' in (tmp_path / "pyproject.toml").read_text(encoding="utf-8")

    def test_second_run_changes_nothing(self, tmp_path: Path) -> None:
        """A refresh is idempotent: the second run in a row changes nothing.

        Given: A project refreshed once against the fake index,
        When: Refreshing again with the same metadata,
        Then: Neither file changes and the second dry run raises no constraint.
        """
        _seed_flow(tmp_path)
        fake = _FakePoetry(tmp_path)
        assert _run_flow(tmp_path, fake) == 0
        project_after_first = (tmp_path / "pyproject.toml").read_bytes()
        lock_after_first = (tmp_path / "poetry.lock").read_bytes()
        assert _run_flow(tmp_path, fake) == 0
        assert (tmp_path / "pyproject.toml").read_bytes() == project_after_first
        assert (tmp_path / "poetry.lock").read_bytes() == lock_after_first
        assert fake.bumps == [["loguru"], []]

    def test_line_endings_are_preserved(self, tmp_path: Path) -> None:
        """A CRLF project file stays CRLF after a bump.

        Given: The scenario's project written with CRLF line endings,
        When: Refreshing,
        Then: The bump is applied and every line still ends in CRLF.
        """
        _seed_flow(tmp_path, newline="\r\n")
        assert _run_flow(tmp_path, _FakePoetry(tmp_path)) == 0
        data = (tmp_path / "pyproject.toml").read_bytes()
        assert b'loguru = "^0.7.3"\r\n' in data
        assert data.count(b"\n") == data.count(b"\r\n")

    def test_failed_lock_restores_both_files(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A failed lock refresh puts both files back byte for byte.

        Given: A Poetry stand-in whose lock refresh fails after writing,
        When: Refreshing,
        Then: The exit status is 1 and both files equal their originals.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        lock_before = (tmp_path / "poetry.lock").read_bytes()
        assert _run_flow(tmp_path, _FakePoetry(tmp_path, lock_returncode=1)) == 1
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert (tmp_path / "poetry.lock").read_bytes() == lock_before
        assert "restored pyproject.toml and poetry.lock" in capsys.readouterr().out

    def test_everything_held_runs_no_poetry(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """When no locked package may move, Poetry is not run at all.

        Given: A fetcher that cannot reach PyPI, so every package is held,
        When: Refreshing,
        Then: The refresh succeeds without calling Poetry or changing a file.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        run = MagicMock()
        with (
            patch(
                "scripts.refresh_python_deps.fetch_release",
                MagicMock(side_effect=OSError("offline")),
            ),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert refresh(tmp_path) == 0
        run.assert_not_called()
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert "nothing to refresh" in capsys.readouterr().out

    def test_dry_run_without_a_dump_bumps_nothing(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A dry run that prints no project leaves the constraints alone.

        Given: A bump call that succeeds but prints no project,
        When: Refreshing,
        Then: The project is unchanged and the lock refresh still runs.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        run = MagicMock(
            side_effect=[_completed(0, stdout="Resolving dependencies...\n"), _completed(0)]
        )
        with (
            patch("scripts.refresh_python_deps.release_cutoff", return_value=_CUTOFF),
            patch("scripts.refresh_python_deps.fetch_release", _index_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert refresh(tmp_path) == 0
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert run.call_count == 2
        assert "printed no project" in capsys.readouterr().out

    def test_both_poetry_calls_carry_the_release_age(self, tmp_path: Path) -> None:
        """Poetry is told the window on both calls, in days.

        Given: The scenario's project and lock,
        When: Refreshing,
        Then: The bump and the lock refresh both run with
            POETRY_SOLVER_MIN_RELEASE_AGE set to MIN_RELEASE_AGE_DAYS.
        """
        _seed_flow(tmp_path)
        run = MagicMock(side_effect=[_completed(0), _completed(0)])
        with (
            patch("scripts.refresh_python_deps.release_cutoff", return_value=_CUTOFF),
            patch("scripts.refresh_python_deps.fetch_release", _index_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert refresh(tmp_path) == 0
        for recorded in run.call_args_list:
            assert recorded.kwargs["env"]["POETRY_SOLVER_MIN_RELEASE_AGE"] == str(
                MIN_RELEASE_AGE_DAYS
            )


class TestMain:
    """Cover the entry point's wiring and tolerance."""

    def _write(self, root: Path) -> None:
        """Seed a project and lock exhibiting the ccxt/aiohttp pin.

        Args:
            root: Directory to write into.
        """
        (root / "pyproject.toml").write_text(_PROJECT, encoding="utf-8")
        (root / "poetry.lock").write_text(_LOCK, encoding="utf-8")

    def test_derived_exclusion_reaches_the_command(self, tmp_path: Path) -> None:
        """Both upstream exact pins and direct upper caps reach Poetry's ``--exclude`` list.

        Given: A project with an upstream-pinned ``aiohttp`` and a direct upper-capped
            ``aioapns`` dependency.
        When: Running ``main()``.
        Then: Both ``aioapns`` and ``aiohttp`` are excluded from ``poetry up --latest``.
        """
        self._write(tmp_path)
        (tmp_path / "pyproject.toml").write_text(
            _PROJECT.replace(
                'loguru = "^0.7.0"\n',
                'loguru = "^0.7.0"\naioapns = ">=4.0,<4.1"\n',
            ),
            encoding="utf-8",
        )
        run = MagicMock(side_effect=[_completed(0), _completed(0)])
        with (
            patch("scripts.refresh_python_deps._default_root", return_value=tmp_path),
            patch("scripts.refresh_python_deps.fetch_release", _mature_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert main() == 0
        assert run.call_args_list[0].args[0][-4:] == [
            "--exclude",
            "aioapns",
            "--exclude",
            "aiohttp",
        ]

    def test_missing_files_are_a_no_op(self, tmp_path: Path) -> None:
        """Without a lock or project file the step does nothing and succeeds."""
        run = MagicMock()
        with (
            patch("scripts.refresh_python_deps._default_root", return_value=tmp_path),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert main() == 0
        run.assert_not_called()

    def test_bump_failure_does_not_fail_the_refresh(self, tmp_path: Path) -> None:
        """A non-zero bump is reported but stays advisory.

        The constraint bump is best-effort; the lock refresh that follows is the
        step that must succeed, so a failure here must not abort the target.
        """
        self._write(tmp_path)
        run = MagicMock(side_effect=[_completed(1, stderr="solver failed"), _completed(0)])
        with (
            patch("scripts.refresh_python_deps._default_root", return_value=tmp_path),
            patch("scripts.refresh_python_deps.fetch_release", _mature_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert main() == 0
        assert (tmp_path / "pyproject.toml").read_text(encoding="utf-8") == _PROJECT
        assert run.call_count == 2


class TestUncoveredEdges:
    """Cover the remaining structural branches."""

    def test_default_root_is_the_repository_root(self) -> None:
        """The script locates the repo as its own parent directory."""
        root = _default_root()
        assert (root / "scripts" / "refresh_python_deps.py").is_file()

    def test_non_table_package_entries_are_skipped(self) -> None:
        """A package list holding a bare value is skipped, not crashed on."""
        assert exactly_pinned_dependencies('package = ["not-a-table"]\n', {"b"}) == []

    def test_group_without_dependency_table_is_skipped(self) -> None:
        """A declared group carrying no dependencies table contributes nothing."""
        text = _PROJECT + "\n[tool.poetry.group.empty]\noptional = true\n"
        assert direct_dependency_names(text) == {"aiohttp", "ccxt", "loguru", "pytest"}

    def test_runs_unrestricted_when_nothing_is_pinned(self, tmp_path: Path) -> None:
        """With no upstream exact pin the bump runs with no exclusions at all."""
        (tmp_path / "pyproject.toml").write_text(_PROJECT, encoding="utf-8")
        (tmp_path / "poetry.lock").write_text(
            '[[package]]\nname = "solo"\nversion = "1.0"\n', encoding="utf-8"
        )
        run = MagicMock(side_effect=[_completed(0), _completed(0)])
        with (
            patch("scripts.refresh_python_deps._default_root", return_value=tmp_path),
            patch("scripts.refresh_python_deps.fetch_release", _mature_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert main() == 0
        assert "--exclude" not in run.call_args_list[0].args[0]


class TestRoundTwoFindings:
    """Cover the r2 review findings on #644: fallback, held rows, PEP 503 and PEP 440."""

    def test_unlockable_bump_falls_back_to_the_original_constraints(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A bump the solver cannot lock no longer blocks the refresh within today's constraints.

        Given: A bumped loguru floor that another package cannot accept,
        When: Refreshing,
        Then: The lock is retried with the original constraints, succeeds,
            and keeps the original project file.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        fake = _FakePoetry(tmp_path, reject='loguru = "^0.7.3"')
        assert _run_flow(tmp_path, fake) == 0
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert len(fake.updated) == 2
        assert locked_versions((tmp_path / "poetry.lock").read_text(encoding="utf-8"))[
            "requests"
        ] == ["2.32.0"]
        assert "retrying the lock refresh with the original constraints" in capsys.readouterr().out

    def test_a_held_package_the_solver_moves_is_rolled_back(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A lock that moves a held package is rejected even when Poetry exits 0.

        Given: A solver that drags held tqdm to a newer release on every attempt,
        When: Refreshing,
        Then: Both attempts are rejected, both files are restored byte for
            byte, the exit status is 1, and tqdm is named.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        lock_before = (tmp_path / "poetry.lock").read_bytes()
        fake = _FakePoetry(tmp_path, drag="tqdm")
        _INDEX["tqdm"]["4.71.0"] = _age(0.01)
        try:
            assert _run_flow(tmp_path, fake) == 1
        finally:
            del _INDEX["tqdm"]["4.71.0"]
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert (tmp_path / "poetry.lock").read_bytes() == lock_before
        out = capsys.readouterr().out
        assert "moved held tqdm 4.70.2" in out
        assert "restored pyproject.toml and poetry.lock" in out

    def test_an_interrupted_lock_restores_both_files(self, tmp_path: Path) -> None:
        """An exception during the lock solve still puts both files back.

        Given: A bump that was written, then a lock call that is interrupted,
        When: Refreshing,
        Then: The interruption propagates and both files equal their originals.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        lock_before = (tmp_path / "poetry.lock").read_bytes()
        fake = _FakePoetry(tmp_path)

        def interrupted(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            """Run the fake bump, then interrupt the lock call.

            Args:
                command: The argument vector.
                **kwargs: Keyword arguments given to ``subprocess.run``.

            Returns:
                The fake bump result.

            Raises:
                KeyboardInterrupt: On the lock call.
            """
            if "update" in command:
                raise KeyboardInterrupt
            return fake(command, **kwargs)

        with (
            patch("scripts.refresh_python_deps.release_cutoff", return_value=_CUTOFF),
            patch("scripts.refresh_python_deps.fetch_release", _index_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", interrupted),
            pytest.raises(KeyboardInterrupt),
        ):
            refresh(tmp_path)
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before
        assert (tmp_path / "poetry.lock").read_bytes() == lock_before

    def test_a_lock_call_that_cannot_start_is_a_failure(self, tmp_path: Path) -> None:
        """An ``OSError`` starting Poetry counts as a failed lock, not a crash.

        Given: A bump that succeeds and a lock call that raises ``OSError``,
        When: Refreshing,
        Then: The exit status is 1 and both files are restored.
        """
        _seed_flow(tmp_path)
        project_before = (tmp_path / "pyproject.toml").read_bytes()
        run = MagicMock(side_effect=[_completed(0), OSError("no poetry"), OSError("no poetry")])
        with (
            patch("scripts.refresh_python_deps.release_cutoff", return_value=_CUTOFF),
            patch("scripts.refresh_python_deps.fetch_release", _index_fetch),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert refresh(tmp_path) == 1
        assert (tmp_path / "pyproject.toml").read_bytes() == project_before

    def test_duplicate_lock_rows_are_all_kept(self) -> None:
        """Marker-specific rows of one package all survive.

        Given: A lock with two numpy rows for different Python markers,
        When: Reading the locked versions,
        Then: Both versions are returned.
        """
        lock = (
            '[[package]]\nname = "numpy"\nversion = "2.0.2"\n\n'
            '[[package]]\nname = "numpy"\nversion = "2.2.1"\n'
        )
        assert locked_versions(lock) == {"numpy": ["2.0.2", "2.2.1"]}
        assert locked_versions(lock + '\n[[package]]\nname = "numpy"\nversion = "2.0.2"\n') == {
            "numpy": ["2.0.2", "2.2.1"]
        }

    def test_any_young_row_holds_the_package(self) -> None:
        """A package is held when any of its locked rows is young.

        Given: tqdm locked at a mature 4.70.1 and a young 4.70.2,
        When: Computing the held packages,
        Then: tqdm is held.
        """
        assert held_packages({"tqdm": ["4.70.1", "4.70.2"]}, _CUTOFF, _index_fetch) == ["tqdm"]

    @pytest.mark.parametrize(
        ("spelling", "normalized"),
        [
            pytest.param("ruamel.yaml", "ruamel-yaml", id="dot"),
            pytest.param("Zope__Interface", "zope-interface", id="run"),
            pytest.param("jaraco.text_-x", "jaraco-text-x", id="mixed_run"),
        ],
    )
    def test_names_fold_as_pep_503_requires(self, spelling: str, normalized: str) -> None:
        """Dots, underscores, dashes and their runs fold to one dash.

        Given: A dependency spelled with dots or separator runs in the lock,
        When: Matching it against our direct dependency names,
        Then: The PEP 503 spelling matches.
        """
        lock = f'[[package]]\nname = "a"\n\n[package.dependencies]\n"{spelling}" = "1.0"\n'
        assert exactly_pinned_dependencies(lock, {normalized}) == [normalized]

    @pytest.mark.parametrize(
        ("old", "new", "raises"),
        [
            pytest.param("^1.0.0rc1", "^1.0.0", True, id="prerelease_to_final"),
            pytest.param("^1.0.0", "^1.0.0.post1", True, id="final_to_post"),
            pytest.param("^1.0.0", "^1.0.0-1", True, id="implicit_post"),
            pytest.param("^1.0.0a1", "^1.0.0b1", True, id="alpha_to_beta"),
            pytest.param("^1.0.0rc1", "^1.0.0rc2", True, id="rc_number"),
            pytest.param("^1.0.0.dev1", "^1.0.0a1", True, id="dev_to_alpha"),
            pytest.param("^1.0.0", "^1.0.0rc1", False, id="final_to_prerelease"),
            pytest.param("^1.0.0.post2", "^1.0.0.post1", False, id="lower_post"),
            pytest.param("^1.0.0", "^1.0.0.dev1", False, id="final_to_dev"),
        ],
    )
    def test_floors_compare_as_pep_440_versions(self, old: str, new: str, raises: bool) -> None:
        """Pre-, post- and dev-releases order as PEP 440 says.

        Given: Two constraints whose floors differ only in a release suffix,
        When: Comparing them,
        Then: Only a PEP 440 higher floor counts as raised.
        """
        assert _raises_floor(old, new) is raises

    def test_missing_lock_is_created_inside_the_window(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A project without a lock gets one locked under the release-age window.

        Given: A project file and no lock,
        When: Running the entry point,
        Then: ``poetry lock`` runs with the window set and its status is returned.
        """
        (tmp_path / "pyproject.toml").write_text(_PROJECT, encoding="utf-8")
        run = MagicMock(return_value=_completed(0))
        with (
            patch("scripts.refresh_python_deps._default_root", return_value=tmp_path),
            patch("scripts.refresh_python_deps.subprocess.run", run),
        ):
            assert main() == 0
        assert run.call_args.args[0][1:] == ["-m", "poetry", "lock", "--no-ansi"]
        assert run.call_args.kwargs["env"]["POETRY_SOLVER_MIN_RELEASE_AGE"] == str(
            MIN_RELEASE_AGE_DAYS
        )
        assert "no lock file; locking" in capsys.readouterr().out


_MARKER_LOCK: Final = (
    '[[package]]\nname = "numpy"\nversion = "1.0"\ngroups = ["main"]\n'
    'markers = "python_version < \\"3.13\\""\n\n'
    '[[package]]\nname = "numpy"\nversion = "2.0"\ngroups = ["main"]\n'
    'markers = {main = "python_version >= \\"3.13\\""}\n\n'
    '[[package]]\nname = "requests"\nversion = "2.32.0"\ngroups = ["main"]\n'
)


class TestRoundThreeFindings:
    """Cover the r3 review finding on marker and group scope of held rows."""

    def test_a_marker_swap_of_held_rows_is_rejected(self, tmp_path: Path) -> None:
        """Held rows keep their marker scope, not just their versions.

        Given: numpy held at 1.0 below Python 3.13 and 2.0 from 3.13 on,
        When: A refreshed lock swaps the two versions across the markers,
        Then: The lock is rejected, although both versions are still present.
        """
        held = held_lock_rows(_MARKER_LOCK, ["numpy"])
        swapped = (
            _MARKER_LOCK.replace('version = "1.0"', 'version = "X"')
            .replace('version = "2.0"', 'version = "1.0"')
            .replace('version = "X"', 'version = "2.0"')
        )
        lock_path = tmp_path / "poetry.lock"
        lock_path.write_text(swapped, encoding="utf-8")
        assert _keeps_held_rows(lock_path, held) is False

    def test_a_group_change_of_a_held_row_is_rejected(self, tmp_path: Path) -> None:
        """A held row that changes group is a different row.

        Given: numpy 1.0 held in the main group,
        When: The refreshed lock moves that row to the dev group,
        Then: The lock is rejected.
        """
        held = held_lock_rows(_MARKER_LOCK, ["numpy"])
        lock_path = tmp_path / "poetry.lock"
        lock_path.write_text(
            _MARKER_LOCK.replace('groups = ["main"]', 'groups = ["dev"]', 1), encoding="utf-8"
        )
        assert _keeps_held_rows(lock_path, held) is False

    def test_an_unchanged_lock_keeps_every_held_row(self, tmp_path: Path) -> None:
        """The same rows, in any order, pass the check.

        Given: The held numpy rows,
        When: The refreshed lock holds the same rows and a moved unheld package,
        Then: The lock is accepted, and only held packages contribute rows.
        """
        held = held_lock_rows(_MARKER_LOCK, ["numpy"])
        assert {row.name for row in held} == {"numpy"}
        lock_path = tmp_path / "poetry.lock"
        lock_path.write_text(_MARKER_LOCK.replace('"2.32.0"', '"2.33.0"'), encoding="utf-8")
        assert _keeps_held_rows(lock_path, held) is True

    def test_malformed_rows_are_skipped(self) -> None:
        """Rows without a name or version, or from another source, contribute nothing.

        Given: A lock with a nameless row, a sourced row and a non-table value,
        When: Reading held rows,
        Then: Nothing is returned, and a non-list package key yields nothing.
        """
        lock = (
            '[[package]]\nversion = "1.0"\n\n'
            '[[package]]\nname = "local"\nversion = "1.0"\n\n[package.source]\ntype = "directory"\nurl = "x"\n'
        )
        assert held_lock_rows(lock, ["local", ""]) == []
        assert held_lock_rows('package = ["x"]\n', ["x"]) == []
        assert held_lock_rows('package = "x"\n', ["x"]) == []
