"""Refresh integrations/snapper-mcp dependencies.

Upgrades direct dependencies of the snapper-mcp integration package to their
latest versions while keeping selected protected dependencies at their existing
version ranges, then removes node_modules while PRESERVING
``package-lock.json`` and reinstalls against that lock.

The upgrade passes npm-check-updates ``--cooldown`` with ``MIN_RELEASE_AGE_DAYS``
(see ``scripts.release_age``), the same window Dependabot and the frontend's
pnpm use. A plain number means days to npm-check-updates. When the latest
version is still inside the window, npm-check-updates falls back to the greatest
version that is old enough, so a dependency is never frozen just because its
latest release is recent.

Mirrors scripts/ui_refresh.py but uses npm (snapper-mcp's package manager of
record) and npm-check-updates for the latest-version bump, since snapper-mcp
ships its own ``package-lock.json`` and is published as a standalone npm
package.

The lock is deliberately kept rather than wiped: npm regenerating a lock from
scratch on a single platform drops the per-platform optional binaries of
transitive native packages (for example rolldown's ``@rolldown/binding-*``
set), so a later ``npm ci`` on another OS or in CI fails with a "missing from
lock file" error. Reifying with ``npm install`` against the existing complete
lock preserves those cross-platform entries while still updating any dependency
whose ``package.json`` range the upgrade widened. ``ui_refresh.py`` does wipe
its lock because pnpm's lockfile records every platform regardless of the host.

``PROTECTED_DEPENDENCIES`` are held at their current ranges rather than bumped
to ``latest`` because a newer major would break an ``npm install`` peer
resolution: ``eslint`` / ``@eslint/js`` are pinned to the major the flat-config
plugins support, and ``typescript`` is held below 6.1.0 because the latest
stable ``@typescript-eslint/*`` (8.x) declares a peer of ``typescript
>=4.8.4 <6.1.0`` and does not yet support TypeScript 7. Un-protect ``typescript``
and bump both together once a stable typescript-eslint widens that peer range.
"""

from pathlib import Path

from scripts.release_age import MIN_RELEASE_AGE_DAYS
from scripts.release_age import npm_before
from scripts.ui_refresh import collect_dependency_specs
from scripts.ui_refresh import guard_against_downgrades
from scripts.ui_refresh import mature_npm_version
from scripts.ui_refresh import read_package_json
from scripts.ui_refresh import remove_node_modules
from scripts.ui_refresh import run_cmd
from scripts.ui_refresh import write_package_json

MCP_DIR_NAME = "integrations/snapper-mcp"
NCU_PACKAGE = "npm-check-updates"
PROTECTED_DEPENDENCIES: tuple[str, ...] = ("eslint", "@eslint/js", "typescript")


def upgrade_dependencies_npm(mcp_dir: Path) -> None:
    """Upgrade direct snapper-mcp dependencies to latest versions, never regressing.

    Runs ``npx --yes npm-check-updates@<version> -u --cooldown <days>``, where
    the version is the newest npm-check-updates release at least
    ``MIN_RELEASE_AGE_DAYS`` old, so npx never fetches a young tool. Excludes
    protected dependency names, so the bumped package.json keeps the protected
    entries at their current major range while every other dependency is
    rewritten to the newest version at least ``MIN_RELEASE_AGE_DAYS`` old.
    npm-check-updates resolves its default ``latest``
    target against the mutable ``latest`` dist-tag, so a stale metadata cache or
    a dist-tag pointing at an older release can rewrite a dependency below the
    committed version. The same downgrade guard used by the UI refresh restores
    any such regression, keeping the snapper-mcp refresh monotonic. The
    subsequent ``npm install`` re-resolves the lock file from the corrected
    package.json, so no interim re-resolve step is needed.

    Args:
        mcp_dir: Path to the snapper-mcp directory containing package.json.
    """
    package_json = mcp_dir / "package.json"
    if not package_json.exists():
        print(f"Skipping dependency upgrade (missing {package_json})")
        return

    ncu_version = mature_npm_version(NCU_PACKAGE)
    if ncu_version is None:
        print(
            f"Skipping dependency upgrade (no npm-check-updates release at least "
            f"{MIN_RELEASE_AGE_DAYS} days old was found)"
        )
        return

    specs_before = collect_dependency_specs(read_package_json(package_json))

    print(
        f"Upgrading snapper-mcp direct dependencies to the newest releases at least {MIN_RELEASE_AGE_DAYS} days old..."
    )
    run_cmd(
        [
            "npx",
            "--yes",
            f"{NCU_PACKAGE}@{ncu_version}",
            "-u",
            "--cooldown",
            str(MIN_RELEASE_AGE_DAYS),
            "--reject",
            ",".join(PROTECTED_DEPENDENCIES),
        ],
        cwd=mcp_dir,
        check=True,
    )

    package_data_after = read_package_json(package_json)
    if guard_against_downgrades(package_data_after, specs_before):
        print("Restoring non-regressing snapper-mcp dependency version ranges...")
        write_package_json(package_json, package_data_after)


def install_dependencies_npm(mcp_dir: Path) -> None:
    """Run npm install in the snapper-mcp directory, inside the release-age window.

    ``--before`` makes npm resolve every package it has to pick, transitive
    ones included, among versions published before the cutoff. Entries the
    lock already holds are kept as they are, so a deliberately adopted young
    version is neither moved nor rejected.

    Args:
        mcp_dir: Path to the snapper-mcp directory where dependencies will
            be installed.
    """
    print("Installing snapper-mcp dependencies...")
    run_cmd(["npm", "install", f"--before={npm_before()}"], cwd=mcp_dir, check=True)
    print("snapper-mcp dependencies refreshed!")


def refresh_mcp(root: Path | None = None) -> None:
    """Run full snapper-mcp refresh - bump deps, wipe node_modules, reinstall.

    The lock file is preserved (see the module docstring) so the per-platform
    optional binaries of transitive native packages survive the refresh; only
    node_modules is removed before ``npm install`` reifies against the lock.

    Args:
        root: Project root directory. Defaults to the parent of the script
            directory.
    """
    if root is None:
        root = Path(__file__).parent.parent
    mcp_dir = root / MCP_DIR_NAME

    if not mcp_dir.exists():
        print(f"Skipping snapper-mcp refresh (missing {mcp_dir})")
        return

    upgrade_dependencies_npm(mcp_dir)
    remove_node_modules(mcp_dir)
    install_dependencies_npm(mcp_dir)


def main() -> int:
    """Entry point for mcp_refresh script.

    Returns:
        Exit code, 0 for success.
    """
    refresh_mcp()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
