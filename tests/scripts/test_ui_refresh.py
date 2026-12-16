"""Tests for UI dependency refresh script."""

import json
import subprocess
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import call
from unittest.mock import patch

import pytest

from scripts.ui_refresh import _current_corepack_version
from scripts.ui_refresh import _version_sort_key
from scripts.ui_refresh import collect_dependency_specs
from scripts.ui_refresh import ensure_corepack_installed
from scripts.ui_refresh import get_dependency_spec
from scripts.ui_refresh import guard_against_downgrades
from scripts.ui_refresh import install_dependencies
from scripts.ui_refresh import main
from scripts.ui_refresh import mature_npm_version
from scripts.ui_refresh import read_package_json
from scripts.ui_refresh import refresh_ui
from scripts.ui_refresh import remove_lock_file
from scripts.ui_refresh import remove_node_modules
from scripts.ui_refresh import restore_dependency_spec
from scripts.ui_refresh import run_cmd
from scripts.ui_refresh import upgrade_corepack
from scripts.ui_refresh import upgrade_dependencies
from scripts.ui_refresh import upgrade_package_manager
from scripts.ui_refresh import write_package_json

_MATURE_STAMP = "2026-01-01T00:00:00.000Z"


def _npm_times(*mature: str, young: tuple[str, ...] = ()) -> str:
    """Render ``npm view <package> time --json`` output.

    Args:
        *mature: Versions published long before any cutoff.
        young: Versions published an hour ago.

    Returns:
        The JSON text npm prints.
    """
    recent = (datetime.now(tz=UTC) - timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%S.000Z")
    times: dict[str, str] = {"created": _MATURE_STAMP, "modified": recent}
    times.update(dict.fromkeys(mature, _MATURE_STAMP))
    times.update(dict.fromkeys(young, recent))
    return json.dumps(times)


class TestRunCmd:
    """Test suite for RunCmd functionality."""

    def test_runs_command_without_shell_on_unix(self) -> None:
        """Verify run_cmd executes without shell on Unix systems.

        Given: IS_WINDOWS is False (Unix environment),
        When: run_cmd is called with a command list,
        Then: subprocess.run is called without shell=True parameter.
        """
        with (
            patch("scripts.ui_refresh.IS_WINDOWS", False),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            run_cmd(["echo", "test"])

            mock_run.assert_called_once_with(["echo", "test"], check=False)

    def test_runs_command_with_shell_on_windows(self) -> None:
        """Verify run_cmd executes with shell on Windows systems.

        Given: IS_WINDOWS is True (Windows environment),
        When: run_cmd is called with a command list,
        Then: subprocess.run is called with shell=True parameter.
        """
        with (
            patch("scripts.ui_refresh.IS_WINDOWS", True),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            run_cmd(["echo", "test"])

            mock_run.assert_called_once_with(["echo", "test"], shell=True, check=False)

    def test_passes_check_parameter(self) -> None:
        """Verify run_cmd forwards the check parameter to subprocess.run.

        Given: Unix environment with mocked subprocess.run,
        When: run_cmd is called with check=True,
        Then: subprocess.run receives check=True in its arguments.
        """
        with (
            patch("scripts.ui_refresh.IS_WINDOWS", False),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            run_cmd(["echo", "test"], check=True)

            mock_run.assert_called_once_with(["echo", "test"], check=True)

    def test_passes_extra_kwargs(self) -> None:
        """Verify run_cmd forwards extra keyword arguments to subprocess.run.

        Given: Unix environment with mocked subprocess.run,
        When: run_cmd is called with capture_output=True and cwd='/tmp',
        Then: subprocess.run receives both extra kwargs along with check parameter.
        """
        with (
            patch("scripts.ui_refresh.IS_WINDOWS", False),
            patch("subprocess.run") as mock_run,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            run_cmd(["echo", "test"], capture_output=True, cwd="/tmp")

            mock_run.assert_called_once_with(
                ["echo", "test"], check=False, capture_output=True, cwd="/tmp"
            )


class TestRemoveLockFile:
    """Test suite for RemoveLockFile functionality."""

    def test_removes_existing_lock_file(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify remove_lock_file deletes existing pnpm-lock.yaml.

        Given: A pnpm-lock.yaml file exists in the target directory,
        When: remove_lock_file is called with that directory,
        Then: The file is deleted, True is returned, and removal message is printed.
        """
        lock_file = tmp_path / "pnpm-lock.yaml"
        lock_file.write_text("lockfile content")

        result = remove_lock_file(tmp_path)

        assert result is True
        assert not lock_file.exists()
        captured = capsys.readouterr()
        assert "Removing pnpm-lock.yaml" in captured.out

    def test_returns_false_when_no_lock_file(self, tmp_path: Path) -> None:
        """Verify remove_lock_file returns False when no lock file exists.

        Given: An empty directory with no pnpm-lock.yaml file,
        When: remove_lock_file is called with that directory,
        Then: False is returned indicating no file was removed.
        """
        result = remove_lock_file(tmp_path)

        assert result is False


class TestRemoveNodeModules:
    """Test suite for RemoveNodeModules functionality."""

    def test_removes_existing_node_modules(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify remove_node_modules deletes existing node_modules directory.

        Given: A node_modules directory with nested packages exists,
        When: remove_node_modules is called with the parent directory,
        Then: The entire node_modules tree is deleted, True is returned, and removal message is printed.
        """
        node_modules = tmp_path / "node_modules"
        node_modules.mkdir()
        (node_modules / "package").mkdir()
        (node_modules / "package" / "index.js").write_text("module.exports = {}")

        result = remove_node_modules(tmp_path)

        assert result is True
        assert not node_modules.exists()
        captured = capsys.readouterr()
        assert "Removing node_modules" in captured.out

    def test_returns_false_when_no_node_modules(self, tmp_path: Path) -> None:
        """Verify remove_node_modules returns False when no directory exists.

        Given: An empty directory with no node_modules subdirectory,
        When: remove_node_modules is called with that directory,
        Then: False is returned indicating no directory was removed.
        """
        result = remove_node_modules(tmp_path)

        assert result is False


class TestEnsureCorepackInstalled:
    """Test suite for EnsureCorepackInstalled functionality."""

    def test_skips_install_when_corepack_available(self) -> None:
        """Verify ensure_corepack_installed skips npm install when corepack exists.

        Given: corepack --version command succeeds (corepack is installed),
        When: ensure_corepack_installed is called,
        Then: Only the version check and corepack enable run, no npm install.
        """
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            ensure_corepack_installed()

            assert mock_run.call_args_list == [
                call(["corepack", "--version"], capture_output=True, check=True),
                call(["corepack", "enable"], check=True),
            ]

    def test_installs_corepack_when_not_found(self, capsys: pytest.CaptureFixture[str]) -> None:
        """Verify ensure_corepack_installed triggers npm install on FileNotFoundError.

        Given: corepack --version raises FileNotFoundError (corepack not installed),
        When: ensure_corepack_installed is called,
        Then: npm install -g corepack is run, followed by corepack enable.
        """
        call_count = 0

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise FileNotFoundError()
            return subprocess.CompletedProcess(args, 0)

        with (
            patch("scripts.ui_refresh.run_cmd", side_effect=side_effect) as mock_run,
            patch("scripts.ui_refresh.mature_npm_version", return_value="0.34.0"),
        ):
            ensure_corepack_installed()

        captured = capsys.readouterr()
        assert "Installing corepack 0.34.0" in captured.out
        assert call_count == 3
        assert mock_run.call_args_list[1] == call(
            ["npm", "install", "-g", "--ignore-scripts", "corepack@0.34.0"], check=True
        )

    def test_installs_corepack_on_called_process_error(self) -> None:
        """Verify ensure_corepack_installed triggers npm install on CalledProcessError.

        Given: corepack --version raises CalledProcessError (corepack broken),
        When: ensure_corepack_installed is called,
        Then: Three commands run: version check, npm install, corepack enable.
        """
        call_count = 0

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            nonlocal call_count
            call_count += 1
            if call_count == 1:
                raise subprocess.CalledProcessError(1, args)
            return subprocess.CompletedProcess(args, 0)

        with (
            patch("scripts.ui_refresh.run_cmd", side_effect=side_effect),
            patch("scripts.ui_refresh.mature_npm_version", return_value="0.34.0"),
        ):
            ensure_corepack_installed()

        assert call_count == 3

    def test_refuses_to_bootstrap_without_a_mature_version(self) -> None:
        """Verify a missing corepack is never installed from the unfiltered latest tag.

        Given: corepack is missing and npm dates no version old enough,
        When: ensure_corepack_installed is called,
        Then: It exits without running any npm install.
        """
        calls: list[list[str]] = []

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            calls.append(args)
            raise FileNotFoundError()

        with (
            patch("scripts.ui_refresh.run_cmd", side_effect=side_effect),
            patch("scripts.ui_refresh.mature_npm_version", return_value=None),
            pytest.raises(SystemExit, match="no corepack release"),
        ):
            ensure_corepack_installed()
        assert calls == [["corepack", "--version"]]


class TestUpgradePackageManager:
    """Test suite for UpgradePackageManager functionality."""

    def test_updates_package_manager_field(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify upgrade_package_manager updates packageManager to latest pnpm.

        Given: package.json with packageManager set to an older pnpm version,
        When: upgrade_package_manager is called and npm reports a newer version,
        Then: packageManager field is updated to the latest version.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()
        package_json = ui_dir / "package.json"
        package_json.write_text(
            json.dumps({"packageManager": "pnpm@10.0.0"}, indent=2) + "\n",
            encoding="utf-8",
        )

        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout=_npm_times("10.30.3"))

            upgrade_package_manager(ui_dir)

        updated = json.loads(package_json.read_text(encoding="utf-8"))
        assert updated["packageManager"] == "pnpm@10.30.3"
        captured = capsys.readouterr()
        assert "Updating packageManager" in captured.out

    def test_skips_when_already_latest(self, tmp_path: Path) -> None:
        """Verify upgrade_package_manager is a no-op when version matches.

        Given: package.json with packageManager already at latest version,
        When: upgrade_package_manager is called,
        Then: package.json is not rewritten.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()
        package_json = ui_dir / "package.json"
        content = json.dumps({"packageManager": "pnpm@10.30.3"}, indent=2) + "\n"
        package_json.write_text(content, encoding="utf-8")

        with (
            patch("scripts.ui_refresh.run_cmd") as mock_run,
            patch("scripts.ui_refresh.write_package_json") as mock_write,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout=_npm_times("10.30.3"))

            upgrade_package_manager(ui_dir)

            mock_write.assert_not_called()

    def test_skips_when_version_unavailable(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify upgrade_package_manager skips when npm view returns empty.

        Given: npm view pnpm version returns empty output,
        When: upgrade_package_manager is called,
        Then: Prints skip message and does not modify package.json.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()

        with (
            patch("scripts.ui_refresh.run_cmd") as mock_run,
            patch("scripts.ui_refresh.write_package_json") as mock_write,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="")

            upgrade_package_manager(ui_dir)

            mock_write.assert_not_called()
            captured = capsys.readouterr()
            assert "Could not determine" in captured.out


class TestUpgradeCorepack:
    """Test suite for corepack upgrade behavior during UI refresh."""

    def test_upgrades_corepack_to_latest_version(self, capsys: pytest.CaptureFixture[str]) -> None:
        """Latest corepack is installed when current version differs."""
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.side_effect = [
                subprocess.CompletedProcess([], 0, stdout=_npm_times("0.35.0")),
                subprocess.CompletedProcess([], 0, stdout="0.34.0\n"),
                subprocess.CompletedProcess([], 0),
                subprocess.CompletedProcess([], 0),
            ]

            upgrade_corepack()

        assert mock_run.call_args_list == [
            call(["npm", "view", "corepack", "time", "--json"], capture_output=True, text=True),
            call(["corepack", "--version"], capture_output=True, text=True, check=True),
            call(["npm", "install", "-g", "--ignore-scripts", "corepack@0.35.0"], check=True),
            call(["corepack", "enable"], check=True),
        ]
        captured = capsys.readouterr()
        assert "Upgrading corepack to 0.35.0 (current: 0.34.0)" in captured.out

    def test_skips_upgrade_when_already_at_latest(self, capsys: pytest.CaptureFixture[str]) -> None:
        """No global install runs when the local corepack already matches latest."""
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.side_effect = [
                subprocess.CompletedProcess([], 0, stdout=_npm_times("0.34.0")),
                subprocess.CompletedProcess([], 0, stdout="0.34.0\n"),
                subprocess.CompletedProcess([], 0),
            ]

            upgrade_corepack()

        assert mock_run.call_args_list == [
            call(["npm", "view", "corepack", "time", "--json"], capture_output=True, text=True),
            call(["corepack", "--version"], capture_output=True, text=True, check=True),
            call(["corepack", "enable"], check=True),
        ]
        captured = capsys.readouterr()
        assert "corepack already at 0.34.0, skipping upgrade" in captured.out

    def test_warns_and_continues_when_install_fails(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A failed global install logs a warning and still enables corepack.

        Reproduces the EACCES scenario where the global npm prefix is owned by
        root and ``npm install -g`` is invoked without elevated privileges:
        the upgrade is skipped, but the broader refresh pipeline continues.
        """

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            _ = kwargs
            if args == ["npm", "view", "corepack", "time", "--json"]:
                return subprocess.CompletedProcess(args, 0, stdout=_npm_times("0.35.0"))
            if args == ["corepack", "--version"]:
                return subprocess.CompletedProcess(args, 0, stdout="0.34.0\n")
            if args[:3] == ["npm", "install", "-g"]:
                raise subprocess.CalledProcessError(243, args)
            return subprocess.CompletedProcess(args, 0)

        with patch("scripts.ui_refresh.run_cmd", side_effect=side_effect) as mock_run:
            upgrade_corepack()

        assert mock_run.call_args_list[-1] == call(["corepack", "enable"], check=True)
        captured = capsys.readouterr()
        assert "Warning: corepack upgrade failed (exit 243)" in captured.out
        assert "continuing with current version 0.34.0" in captured.out

    def test_handles_unknown_current_version_when_install_fails(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Warning surfaces 'unknown' when corepack --version itself is unusable."""

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            _ = kwargs
            if args == ["npm", "view", "corepack", "time", "--json"]:
                return subprocess.CompletedProcess(args, 0, stdout=_npm_times("0.35.0"))
            if args == ["corepack", "--version"]:
                raise FileNotFoundError()
            if args[:3] == ["npm", "install", "-g"]:
                raise subprocess.CalledProcessError(1, args)
            return subprocess.CompletedProcess(args, 0)

        with patch("scripts.ui_refresh.run_cmd", side_effect=side_effect):
            upgrade_corepack()

        captured = capsys.readouterr()
        assert "Upgrading corepack to 0.35.0 (current: unknown)" in captured.out
        assert "continuing with current version unknown" in captured.out

    def test_returns_none_when_corepack_version_output_is_empty(self) -> None:
        """Empty stdout from corepack --version is treated as unavailable."""
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="\n")

            assert _current_corepack_version() is None

    def test_returns_none_when_corepack_version_call_fails(self) -> None:
        """A non-zero corepack --version exit yields None rather than raising."""
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.side_effect = subprocess.CalledProcessError(1, ["corepack", "--version"])

            assert _current_corepack_version() is None

    def test_skips_upgrade_when_latest_version_is_unknown(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Empty npm output leaves corepack enabled but skips the upgrade step."""
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.side_effect = [
                subprocess.CompletedProcess([], 0, stdout=""),
                subprocess.CompletedProcess([], 0),
            ]

            upgrade_corepack()

        assert mock_run.call_args_list == [
            call(["npm", "view", "corepack", "time", "--json"], capture_output=True, text=True),
            call(["corepack", "enable"], check=True),
        ]
        captured = capsys.readouterr()
        assert "Could not determine latest corepack version" in captured.out


class TestUpgradeDependencies:
    """Test suite for UpgradeDependencies functionality."""

    def test_skips_upgrade_when_no_package_json(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify upgrade_dependencies skips when package.json is missing.

        Given: A directory without package.json,
        When: upgrade_dependencies is called with that directory,
        Then: Prints skip message and returns without running pnpm.
        """
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            upgrade_dependencies(tmp_path)

            mock_run.assert_not_called()
            captured = capsys.readouterr()
            assert "Skipping dependency upgrade" in captured.out

    def test_runs_pnpm_upgrade_when_package_json_exists(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify upgrade_dependencies runs pnpm up when package.json exists.

        Given: A directory with package.json,
        When: upgrade_dependencies is called,
        Then: Runs 'pnpm up --latest' with cwd set to target directory.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text("{}")

        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            upgrade_dependencies(tmp_path)

            mock_run.assert_called_once_with(["pnpm", "up", "--latest"], cwd=tmp_path, check=True)
            captured = capsys.readouterr()
            assert "Upgrading UI direct dependencies" in captured.out

    def test_restores_protected_deps_after_latest_upgrade(self, tmp_path: Path) -> None:
        """Verify upgrade_dependencies restores protected deps after pnpm up --latest.

        Given: A package.json with eslint and @eslint/js pinned to 9.x ranges,
        When: upgrade_dependencies runs and the upgrade step rewrites both to 10.x,
        Then: package.json is restored to the original version specs.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text(
            json.dumps(
                {
                    "name": "snapper-ui",
                    "devDependencies": {
                        "eslint": "^9.39.2",
                        "@eslint/js": "^9.39.2",
                        "eslint-plugin-react": "^7.37.5",
                    },
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            _ = kwargs
            if args == ["pnpm", "up", "--latest"]:
                data = json.loads(package_json.read_text(encoding="utf-8"))
                data["devDependencies"]["eslint"] = "^10.0.0"
                data["devDependencies"]["@eslint/js"] = "^10.0.0"
                package_json.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
            return subprocess.CompletedProcess(args, 0)

        with patch("scripts.ui_refresh.run_cmd", side_effect=side_effect) as mock_run:
            upgrade_dependencies(tmp_path)

        updated = json.loads(package_json.read_text(encoding="utf-8"))
        assert updated["devDependencies"]["eslint"] == "^9.39.2"
        assert updated["devDependencies"]["@eslint/js"] == "^9.39.2"
        assert mock_run.call_args_list == [
            call(["pnpm", "up", "--latest"], cwd=tmp_path, check=True),
            call(["pnpm", "up"], cwd=tmp_path, check=True),
        ]

    def test_protects_typescript_against_native_major_upgrade(self, tmp_path: Path) -> None:
        """Verify upgrade_dependencies pins typescript when pnpm up --latest bumps it to 7.x.

        Given: A package.json with typescript pinned to a 6.x range,
        When: upgrade_dependencies runs and the upgrade step rewrites it to 7.x,
        Then: package.json is restored to the original 6.x spec so the native
            TypeScript 7 compiler cannot break openapi-typescript codegen.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text(
            json.dumps(
                {
                    "name": "snapper-ui",
                    "devDependencies": {"typescript": "^6.0.3"},
                },
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            _ = kwargs
            if args == ["pnpm", "up", "--latest"]:
                data = json.loads(package_json.read_text(encoding="utf-8"))
                data["devDependencies"]["typescript"] = "^7.0.2"
                package_json.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
            return subprocess.CompletedProcess(args, 0)

        with patch("scripts.ui_refresh.run_cmd", side_effect=side_effect) as mock_run:
            upgrade_dependencies(tmp_path)

        updated = json.loads(package_json.read_text(encoding="utf-8"))
        assert updated["devDependencies"]["typescript"] == "^6.0.3"
        assert mock_run.call_args_list == [
            call(["pnpm", "up", "--latest"], cwd=tmp_path, check=True),
            call(["pnpm", "up"], cwd=tmp_path, check=True),
        ]

    def test_does_not_write_or_reresolve_when_no_change_needed(self, tmp_path: Path) -> None:
        """Verify upgrade_dependencies skips the rewrite and re-resolve when nothing changes.

        Given: package.json includes eslint in a protected range,
        When: pnpm up --latest does not modify any spec (no restore, no downgrade),
        Then: write_package_json is not called and only the single latest upgrade runs.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text(
            json.dumps(
                {"devDependencies": {"eslint": "^9.39.2", "@eslint/js": "^9.39.2"}},
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

        with (
            patch("scripts.ui_refresh.run_cmd") as mock_run,
            patch("scripts.ui_refresh.write_package_json") as mock_write,
        ):
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            upgrade_dependencies(tmp_path)

            mock_write.assert_not_called()
            mock_run.assert_called_once_with(["pnpm", "up", "--latest"], cwd=tmp_path, check=True)

    def test_restores_downgraded_dep_after_latest_upgrade(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify upgrade_dependencies reverses an accidental downgrade from pnpm up --latest.

        Given: package.json pins knip ^6.18.0 and typescript-eslint ^8.62.0,
        When: pnpm up --latest lowers both to ^6.17.2 / ^8.61.1 (stale registry),
        Then: the prior higher specs are restored and pnpm up re-resolves the ranges.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text(
            json.dumps(
                {"devDependencies": {"knip": "^6.18.0", "typescript-eslint": "^8.62.0"}},
                indent=2,
            )
            + "\n",
            encoding="utf-8",
        )

        def side_effect(args: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
            _ = kwargs
            if args == ["pnpm", "up", "--latest"]:
                data = json.loads(package_json.read_text(encoding="utf-8"))
                data["devDependencies"]["knip"] = "^6.17.2"
                data["devDependencies"]["typescript-eslint"] = "^8.61.1"
                package_json.write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")
            return subprocess.CompletedProcess(args, 0)

        with patch("scripts.ui_refresh.run_cmd", side_effect=side_effect) as mock_run:
            upgrade_dependencies(tmp_path)

        updated = json.loads(package_json.read_text(encoding="utf-8"))
        assert updated["devDependencies"]["knip"] == "^6.18.0"
        assert updated["devDependencies"]["typescript-eslint"] == "^8.62.0"
        assert mock_run.call_args_list == [
            call(["pnpm", "up", "--latest"], cwd=tmp_path, check=True),
            call(["pnpm", "up"], cwd=tmp_path, check=True),
        ]
        captured = capsys.readouterr()
        assert "Preventing downgrade of knip" in captured.out


class TestVersionSortKey:
    """Test suite for the version spec comparison key."""

    def test_parses_stable_caret_range(self) -> None:
        """A caret range yields its (major, minor, patch) tuple."""
        assert _version_sort_key("^6.18.0") == (6, 18, 0)

    def test_parses_pinned_and_tilde_ranges(self) -> None:
        """Pinned and tilde ranges resolve to their concrete triples."""
        assert _version_sort_key("1.2.3") == (1, 2, 3)
        assert _version_sort_key("~2.0.5") == (2, 0, 5)

    def test_parses_version_after_a_non_numeric_prefix(self) -> None:
        """A concrete triple after a package alias remains comparable."""
        assert _version_sort_key("npm:example@12.34.56") == (12, 34, 56)

    def test_returns_none_for_prerelease(self) -> None:
        """A prerelease pin is treated as not safely comparable."""
        assert _version_sort_key("^8.62.0-rc.1") is None

    def test_returns_none_for_non_version_spec(self) -> None:
        """Specs without a stable triple are not comparable."""
        assert _version_sort_key("workspace:*") is None
        assert _version_sort_key("1.2.x") is None
        assert _version_sort_key("9" * 10_000) is None


class TestCollectDependencySpecs:
    """Test suite for direct dependency spec collection."""

    def test_collects_strings_and_skips_non_dict_and_non_string(self) -> None:
        """String specs are captured; non-dict sections and non-string specs are skipped.

        Given: dependencies with a string and a numeric spec, plus a non-dict devDependencies,
        When: collect_dependency_specs walks the sections,
        Then: only the string spec from the dict section is recorded.
        """
        package_data: dict[str, Any] = {
            "dependencies": {"a": "^1.0.0", "b": 5},
            "devDependencies": "not-a-dict",
        }

        result = collect_dependency_specs(package_data)

        assert result == {"a": ("dependencies", "^1.0.0")}


class TestGuardAgainstDowngrades:
    """Test suite for the downgrade guard."""

    def test_restores_spec_when_version_regressed(self) -> None:
        """A spec lowered below its prior version is restored to the higher range."""
        package_data: dict[str, Any] = {"devDependencies": {"knip": "^6.17.2"}}
        specs_before = {"knip": ("devDependencies", "^6.18.0")}

        modified = guard_against_downgrades(package_data, specs_before)

        assert modified is True
        assert package_data["devDependencies"]["knip"] == "^6.18.0"

    def test_keeps_spec_when_version_advanced(self) -> None:
        """A genuine upgrade is left untouched."""
        package_data: dict[str, Any] = {"devDependencies": {"knip": "^6.19.0"}}
        specs_before = {"knip": ("devDependencies", "^6.18.0")}

        modified = guard_against_downgrades(package_data, specs_before)

        assert modified is False
        assert package_data["devDependencies"]["knip"] == "^6.19.0"

    def test_skips_dependency_absent_after_upgrade(self) -> None:
        """A dependency removed by the upgrade is ignored by the guard."""
        package_data: dict[str, Any] = {"devDependencies": {}}
        specs_before = {"knip": ("devDependencies", "^6.18.0")}

        assert guard_against_downgrades(package_data, specs_before) is False

    def test_skips_uncomparable_prior_spec(self) -> None:
        """A non-comparable prior spec disables the guard for that dependency."""
        package_data: dict[str, Any] = {"dependencies": {"pkg": "^1.2.3"}}
        specs_before = {"pkg": ("dependencies", "workspace:*")}

        assert guard_against_downgrades(package_data, specs_before) is False
        assert package_data["dependencies"]["pkg"] == "^1.2.3"

    def test_skips_uncomparable_resolved_spec(self) -> None:
        """A non-comparable resolved spec disables the guard for that dependency."""
        package_data: dict[str, Any] = {"dependencies": {"pkg": "workspace:*"}}
        specs_before = {"pkg": ("dependencies", "^1.2.3")}

        assert guard_against_downgrades(package_data, specs_before) is False
        assert package_data["dependencies"]["pkg"] == "workspace:*"


class TestPackageJsonHelpers:
    """Test suite for package.json helper functions."""

    def test_read_package_json_raises_on_non_object(self, tmp_path: Path) -> None:
        """Verify read_package_json rejects non-object JSON.

        Given: A package.json file containing a JSON array,
        When: read_package_json is called,
        Then: ValueError is raised.
        """
        package_json = tmp_path / "package.json"
        package_json.write_text("[]\n", encoding="utf-8")

        with pytest.raises(ValueError):
            read_package_json(package_json)

    def test_write_package_json_roundtrips(self, tmp_path: Path) -> None:
        """Verify write_package_json writes valid JSON that can be read back.

        Given: A dictionary to write,
        When: write_package_json writes it,
        Then: json.loads reads the same structure.
        """
        package_json = tmp_path / "package.json"
        data: dict[str, object] = {"name": "snapper-ui", "devDependencies": {"eslint": "^9.39.2"}}
        write_package_json(package_json, data)

        loaded = json.loads(package_json.read_text(encoding="utf-8"))
        assert loaded == data

    def test_restore_dependency_spec_moves_between_sections(self) -> None:
        """Verify restore_dependency_spec moves dependency to target section.

        Given: Dependency exists in dependencies,
        When: restoring it into devDependencies with a specific version,
        Then: it is removed from dependencies and present in devDependencies.
        """
        package_data: dict[str, Any] = {
            "dependencies": {"eslint": "^10.0.0"},
            "devDependencies": {},
        }

        modified = restore_dependency_spec(package_data, "eslint", "devDependencies", "^9.39.2")

        assert modified is True
        assert "eslint" not in package_data["dependencies"]
        assert package_data["devDependencies"]["eslint"] == "^9.39.2"

    def test_get_dependency_spec_returns_none_for_non_string_spec(self) -> None:
        """Verify get_dependency_spec returns a section with None for non-string values.

        Given: A dependency present with a non-string value,
        When: get_dependency_spec is called,
        Then: It returns the section name and a None spec.
        """
        package_data: dict[str, Any] = {"dependencies": {"eslint": 123}}
        section, spec = get_dependency_spec(package_data, "eslint")
        assert section == "dependencies"
        assert spec is None

    def test_restore_dependency_spec_creates_target_section_when_missing(self) -> None:
        """Verify restore_dependency_spec creates the target section when absent.

        Given: Target section does not exist,
        When: restoring a dependency into that section,
        Then: The section is created and dependency spec is set.
        """
        package_data: dict[str, Any] = {"dependencies": {}}
        modified = restore_dependency_spec(package_data, "eslint", "devDependencies", "^9.39.2")
        assert modified is True
        assert package_data["devDependencies"]["eslint"] == "^9.39.2"

    def test_restore_dependency_spec_is_noop_when_already_matches(self) -> None:
        """Verify restore_dependency_spec returns False when no change is needed.

        Given: Dependency already exists in the target section with the same spec,
        When: restore_dependency_spec is called,
        Then: It returns False and leaves data unchanged.
        """
        package_data: dict[str, Any] = {"devDependencies": {"eslint": "^9.39.2"}}
        modified = restore_dependency_spec(package_data, "eslint", "devDependencies", "^9.39.2")
        assert modified is False
        assert package_data["devDependencies"]["eslint"] == "^9.39.2"

    def test_restore_dependency_spec_does_not_delete_when_dependency_disappears(self) -> None:
        """Verify restore_dependency_spec handles missing key at delete time.

        Given: A mapping that reports a dependency for discovery but not for deletion,
        When: restore_dependency_spec attempts to move it,
        Then: It skips deletion safely and still applies the target spec.
        """

        class FlakyDict(dict[str, Any]):
            """Dictionary that changes get() behavior after first access."""

            def __init__(self, *args: object, **kwargs: object) -> None:
                super().__init__(*args, **kwargs)
                self._dependencies_reads = 0

            def get(self, key: str, default: Any = None) -> Any:
                if key == "dependencies":
                    self._dependencies_reads += 1
                    if self._dependencies_reads >= 2:
                        return default
                return super().get(key, default)

        package_data: dict[str, Any] = FlakyDict({"dependencies": {"eslint": "^10.0.0"}})

        modified = restore_dependency_spec(package_data, "eslint", "devDependencies", "^9.39.2")

        assert modified is True
        assert package_data["devDependencies"]["eslint"] == "^9.39.2"


class TestInstallDependencies:
    """Test suite for InstallDependencies functionality."""

    def test_runs_pnpm_install(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        """Verify install_dependencies runs pnpm install in target directory.

        Given: A target directory path and mocked run_cmd,
        When: install_dependencies is called with that directory,
        Then: 'pnpm install' is executed with cwd set to target and check=True, with progress messages printed.
        """
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0)

            install_dependencies(tmp_path)

            mock_run.assert_called_once_with(["pnpm", "install"], cwd=tmp_path, check=True)
            captured = capsys.readouterr()
            assert "Installing UI dependencies" in captured.out
            assert "UI dependencies refreshed" in captured.out


class TestRefreshUi:
    """Test suite for RefreshUi functionality."""

    def test_full_refresh_flow(self, tmp_path: Path) -> None:
        """Verify refresh_ui performs complete cleanup and reinstall.

        Given: A frontend directory with pnpm-lock.yaml and node_modules,
        When: refresh_ui is called with the project root,
        Then: Both lock file and node_modules are removed before reinstalling dependencies.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()
        package_json = ui_dir / "package.json"
        package_json.write_text(
            json.dumps({"packageManager": "pnpm@10.30.3"}, indent=2) + "\n",
            encoding="utf-8",
        )
        lock_file = ui_dir / "pnpm-lock.yaml"
        lock_file.write_text("content")
        node_modules = ui_dir / "node_modules"
        node_modules.mkdir()

        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout=_npm_times("10.30.3"))

            refresh_ui(tmp_path)

            assert not lock_file.exists()
            assert not node_modules.exists()

    def test_refresh_with_default_root(self) -> None:
        """Verify refresh_ui works when called without explicit root path.

        Given: All refresh helper functions are mocked,
        When: refresh_ui is called without arguments,
        Then: The function executes successfully using default project root.
        """
        with (
            patch("scripts.ui_refresh.ensure_corepack_installed"),
            patch("scripts.ui_refresh.upgrade_corepack"),
            patch("scripts.ui_refresh.upgrade_package_manager"),
            patch("scripts.ui_refresh.upgrade_dependencies"),
            patch("scripts.ui_refresh.remove_lock_file"),
            patch("scripts.ui_refresh.remove_node_modules"),
            patch("scripts.ui_refresh.install_dependencies"),
        ):
            refresh_ui()


class TestMain:
    """Test suite for Main functionality."""

    def test_returns_zero(self) -> None:
        """Verify main returns exit code 0 on success.

        Given: refresh_ui function is mocked to succeed,
        When: main is called,
        Then: Exit code 0 is returned indicating successful execution.
        """
        with patch("scripts.ui_refresh.refresh_ui"):
            result = main()

        assert result == 0


class TestMatureToolVersions:
    """Cover the release-age window and the no-downgrade rule for pnpm and corepack."""

    def test_package_manager_never_moves_down_past_a_young_release(self, tmp_path: Path) -> None:
        """A young newest pnpm never pulls the pin down to an older mature one.

        Given: packageManager pnpm@12.29.0, a young 12.30.0 and a mature 12.28.0,
        When: upgrade_package_manager is called,
        Then: package.json is not rewritten.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()
        (ui_dir / "package.json").write_text(
            json.dumps({"packageManager": "pnpm@12.29.0"}) + "\n", encoding="utf-8"
        )
        times = _npm_times("12.28.0", "12.29.0", young=("12.30.0",))
        with (
            patch(
                "scripts.ui_refresh.run_cmd",
                return_value=subprocess.CompletedProcess([], 0, stdout=times),
            ),
            patch("scripts.ui_refresh.write_package_json") as mock_write,
        ):
            upgrade_package_manager(ui_dir)
        mock_write.assert_not_called()

    def test_package_manager_takes_the_newest_mature_stable_release(self, tmp_path: Path) -> None:
        """The pin moves to the newest stable release old enough, skipping prereleases.

        Given: pnpm@12.20.0, a mature 12.29.0, a mature 13.0.0-alpha.0 and a young 12.30.0,
        When: upgrade_package_manager is called,
        Then: packageManager becomes pnpm@12.29.0.
        """
        ui_dir = tmp_path / "frontend"
        ui_dir.mkdir()
        package_json = ui_dir / "package.json"
        package_json.write_text(
            json.dumps({"packageManager": "pnpm@12.20.0"}) + "\n", encoding="utf-8"
        )
        times = _npm_times("12.29.0", "13.0.0-alpha.0", young=("12.30.0",))
        with patch(
            "scripts.ui_refresh.run_cmd",
            return_value=subprocess.CompletedProcess([], 0, stdout=times),
        ):
            upgrade_package_manager(ui_dir)
        assert (
            json.loads(package_json.read_text(encoding="utf-8"))["packageManager"] == "pnpm@12.29.0"
        )

    def test_corepack_never_moves_down_past_a_young_release(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """A young newest corepack never installs an older mature one over the current.

        Given: corepack 0.34.0 installed, a young 0.35.0 and a mature 0.33.0,
        When: upgrade_corepack is called,
        Then: No global install runs and corepack is still enabled.
        """
        with patch("scripts.ui_refresh.run_cmd") as mock_run:
            mock_run.side_effect = [
                subprocess.CompletedProcess([], 0, stdout=_npm_times("0.33.0", young=("0.35.0",))),
                subprocess.CompletedProcess([], 0, stdout="0.34.0\n"),
                subprocess.CompletedProcess([], 0),
            ]
            upgrade_corepack()
        assert mock_run.call_args_list[-1] == call(["corepack", "enable"], check=True)
        assert mock_run.call_count == 3
        assert (
            "corepack 0.34.0 is not older than 0.33.0, skipping upgrade" in capsys.readouterr().out
        )

    @pytest.mark.parametrize(
        "stdout",
        [
            pytest.param("not json", id="not_json"),
            pytest.param("[]", id="not_an_object"),
            pytest.param(
                '{"1.0.0": 7, "1.1.0": "later", "created": "2026-01-01T00:00:00Z"}', id="no_dates"
            ),
        ],
    )
    def test_unreadable_times_yield_no_version(self, stdout: str) -> None:
        """Output that dates no stable release yields no candidate.

        Given: npm output that is not JSON, not an object, or dates nothing,
        When: Asking for the newest mature version,
        Then: None is returned.
        """
        with patch(
            "scripts.ui_refresh.run_cmd",
            return_value=subprocess.CompletedProcess([], 0, stdout=stdout),
        ):
            assert mature_npm_version("pnpm") is None
