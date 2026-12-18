"""Synchronize pre-commit hook versions with pyproject.toml.

Reads dependency versions from pyproject.toml and updates the corresponding
hook revisions in .pre-commit-config.yaml only when the candidate tag exists
as a final release on the hook repository itself, is strictly newer than the
existing revision, and has a verifiable publication date at least
``MIN_RELEASE_AGE_DAYS`` old (see ``scripts.release_age``).
"""

import json
import os
import re
import sys
import tomllib
import urllib.parse
import urllib.request
from collections.abc import Callable
from collections.abc import Mapping
from datetime import datetime
from pathlib import Path
from typing import Any
from typing import Final
from typing import cast

from scripts.release_age import MIN_RELEASE_AGE_DAYS
from scripts.release_age import parse_timestamp
from scripts.release_age import release_cutoff
from snapper.core.json_types import JsonValue
from snapper.infrastructure.security.path_validation import canonical_directory
from snapper.infrastructure.security.path_validation import resolve_path_within_root

PRECOMMIT_CONFIG_FILENAME: Final = ".pre-commit-config.yaml"
DEFAULT_PYPROJECT_PATH: Final = Path("pyproject.toml")
DEFAULT_CONFIG_PATH: Final = Path(PRECOMMIT_CONFIG_FILENAME)
_GITHUB_RELEASE_URL: Final = "https://api.github.com/repos/{owner}/{repo}/releases/tags/{tag}"
_GITHUB_REPO_RE: Final[re.Pattern[str]] = re.compile(
    r"^https://github\.com/(?P<owner>[\w.-]+)/(?P<repo>[\w.-]+?)(?:\.git)?/?$"
)
_VERSION_KEY_RE: Final[re.Pattern[str]] = re.compile(r"^v?(\d+(?:\.\d+)*)$")
_FETCH_TIMEOUT_SECONDS: Final = 30
_USER_AGENT: Final = "snapper-sync-precommit"

type HookReleaseFetcher = Callable[[str, str, str], JsonValue]


def extract_version(raw_value: object, prefix: str = "") -> str:
    """Extract version string from dependency specification.

    Handles both string versions ("^1.0.0") and dict versions ({"version": "^1.0.0"}).

    Args:
        raw_value: Dependency value from pyproject.toml (string or mapping).
        prefix: Optional prefix to prepend to the version string.

    Returns:
        Cleaned version string with optional prefix applied.
    """
    if isinstance(raw_value, Mapping):
        mapping = cast(Mapping[str, Any], raw_value)
        value = mapping.get("version", "")
        if isinstance(value, str):
            raw_value = value
        elif value is None:
            raw_value = ""
        else:
            raw_value = str(value)
    if not isinstance(raw_value, str):
        raise ValueError("Unsupported dependency version format")
    version = raw_value.lstrip("^")
    if prefix and not version.startswith(prefix):
        return f"{prefix}{version}"
    return version


def load_versions(pyproject_path: Path = DEFAULT_PYPROJECT_PATH) -> dict[str, str]:
    """Load tool versions from pyproject.toml.

    Args:
        pyproject_path: Path to the pyproject.toml file.

    Returns:
        Dictionary mapping tool names to their version strings.
    """
    data = tomllib.loads(pyproject_path.read_text(encoding="utf-8"))
    dev_deps = data["tool"]["poetry"]["group"]["dev"]["dependencies"]
    return {
        "ruff": extract_version(dev_deps["ruff"], prefix="v"),
        "black": extract_version(dev_deps["black"]),
        "isort": extract_version(dev_deps["isort"]),
    }


def parse_github_repo(repo_url: str) -> tuple[str, str] | None:
    """Extract the GitHub ``(owner, repo)`` pair from a hook repository URL.

    Args:
        repo_url: Repository URL declared in ``.pre-commit-config.yaml``.

    Returns:
        The ``(owner, repo)`` tuple for an HTTPS GitHub URL, or ``None``.
    """
    match = _GITHUB_REPO_RE.match(repo_url.strip())
    if match is None:
        return None
    return match.group("owner"), match.group("repo")


def _version_key(rev: str) -> tuple[int, ...] | None:
    """Parse a version-shaped revision tag into numeric segments.

    Args:
        rev: Revision tag such as ``v0.17.7`` or ``26.12.0``.

    Returns:
        Tuple of numeric segments, or ``None`` when ``rev`` is not version-shaped.
    """
    match = _VERSION_KEY_RE.match(rev)
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _is_older_or_same(candidate: str, current: str) -> bool:
    """Report whether ``candidate`` is older than or equivalent to ``current``.

    Args:
        candidate: Proposed hook revision from ``pyproject.toml``.
        current: Existing hook revision in ``.pre-commit-config.yaml``.

    Returns:
        ``True`` when ``candidate`` must not replace ``current`` because it is
        equal or older.
    """
    candidate_key = _version_key(candidate)
    current_key = _version_key(current)
    if candidate_key is None or current_key is None:
        return candidate == current
    width = max(len(candidate_key), len(current_key))
    padded_candidate = candidate_key + (0,) * (width - len(candidate_key))
    padded_current = current_key + (0,) * (width - len(current_key))
    return padded_candidate <= padded_current


def fetch_github_release(owner: str, repo: str, tag: str) -> JsonValue:
    """Fetch one tag's release metadata from the hook repository on GitHub.

    Args:
        owner: GitHub repository owner.
        repo: GitHub repository name.
        tag: Candidate Git tag to verify.

    Returns:
        Decoded JSON payload from GitHub's release-by-tag endpoint.
    """
    url = _GITHUB_RELEASE_URL.format(
        owner=urllib.parse.quote(owner, safe=""),
        repo=urllib.parse.quote(repo, safe=""),
        tag=urllib.parse.quote(tag, safe=""),
    )
    headers = {
        "Accept": "application/vnd.github+json",
        "User-Agent": _USER_AGENT,
    }
    token = os.environ.get("GH_TOKEN") or os.environ.get("GITHUB_TOKEN")
    if token:
        headers["Authorization"] = f"Bearer {token}"
    request = urllib.request.Request(url, headers=headers)
    with urllib.request.urlopen(request, timeout=_FETCH_TIMEOUT_SECONDS) as response:
        body = response.read()
    payload: JsonValue = json.loads(body.decode("utf-8"))
    return payload


def verify_hook_release(
    repo_slug: tuple[str, str],
    tag: str,
    cutoff: datetime,
    fetcher: HookReleaseFetcher,
) -> str | None:
    """Check whether ``tag`` is a mature final release on ``repo_slug``.

    Args:
        repo_slug: Hook repository ``(owner, repo)`` pair.
        tag: Candidate revision tag.
        cutoff: Latest publication timestamp allowed by the cooldown policy.
        fetcher: Callable returning GitHub's release-by-tag JSON payload.

    Returns:
        ``None`` when the release is eligible, or a short reason string why
        the existing revision must be kept.
    """
    owner, repo = repo_slug
    try:
        payload = fetcher(owner, repo, tag)
    except (OSError, ValueError):
        return "tag release missing or unreadable"
    if not isinstance(payload, dict):
        return "unverifiable release metadata"
    if payload.get("draft") is not False or payload.get("prerelease") is not False:
        return "release is draft or prerelease"
    if payload.get("tag_name") != tag:
        return "release tag mismatch"
    published = payload.get("published_at")
    stamp = parse_timestamp(published) if isinstance(published, str) else None
    if stamp is None:
        return "release publication date cannot be verified"
    if stamp > cutoff:
        return f"release younger than {MIN_RELEASE_AGE_DAYS} days"
    return None


def _match_managed_repo(stripped_line: str) -> tuple[str | None, tuple[str, str] | None]:
    """Identify a managed hook repo line and parse its GitHub owner/repo slug.

    Args:
        stripped_line: Trimmed ``repo:`` line from ``.pre-commit-config.yaml``.

    Returns:
        Tuple of ``(tool_name, repo_slug)`` or ``(None, None)`` for unmanaged repos.
    """
    repo_url = stripped_line.split("repo:", 1)[1].split("#", 1)[0].strip().strip("'\"")
    if "ruff-pre-commit" in repo_url:
        return "ruff", parse_github_repo(repo_url)
    if "psf/black" in repo_url:
        return "black", parse_github_repo(repo_url)
    if "pycqa/isort" in repo_url:
        return "isort", parse_github_repo(repo_url)
    return None, None


def _resolve_hook_line(
    line: str,
    active: tuple[str, tuple[str, str] | None],
    expected_revs: Mapping[str, str],
    cutoff: datetime,
    release_fetcher: HookReleaseFetcher,
) -> tuple[str, str | None]:
    """Resolve one ``rev:`` line against the hook repository release-age policy.

    Args:
        line: Original ``rev:`` line from ``.pre-commit-config.yaml``.
        active: Active managed ``(tool_name, repo_slug)`` pair.
        expected_revs: Candidate hook revisions from ``pyproject.toml``.
        cutoff: Latest publication timestamp allowed by the cooldown policy.
        release_fetcher: Callable fetching release metadata from the hook repo.

    Returns:
        Tuple of ``(resulting_line, applied_rev_or_none)``.
    """
    tool, repo_slug = active
    current_rev = line.strip().removeprefix("rev:").split("#", 1)[0].strip().strip("'\"")
    candidate = expected_revs.get(tool, "")
    if not candidate or _is_older_or_same(candidate, current_rev):
        if candidate and candidate != current_rev:
            print(f"Keeping {tool} hook at {current_rev} (candidate {candidate} is not newer)")
        return line, None
    if repo_slug is None:
        print(f"Keeping {tool} hook at {current_rev} (non-GitHub hook repository URL)")
        return line, None
    reason = verify_hook_release(repo_slug, candidate, cutoff, release_fetcher)
    if reason is not None:
        print(f"Keeping {tool} hook at {current_rev} ({candidate}: {reason})")
        return line, None
    indent = line.split("rev:", 1)[0]
    return f"{indent}rev: {candidate}", candidate


def _validate_config_path(config_path: Path) -> None:
    """Validate that callers request the root pre-commit config file.

    Args:
        config_path: Path to the .pre-commit-config.yaml file.

    Raises:
        ValueError: If path contains traversal or targets wrong filename.
    """
    if ".." in config_path.parts:
        raise ValueError(f"Config path must not contain '..' components: {config_path}")
    if config_path.is_absolute() or len(config_path.parts) != 1:
        raise ValueError(f"Config path must stay in current working directory: {config_path}")
    if config_path.name != PRECOMMIT_CONFIG_FILENAME:
        raise ValueError(f"Config path must target {PRECOMMIT_CONFIG_FILENAME}: {config_path}")


def _precommit_config_path() -> Path:
    """Return the fixed config file path in the current working directory.

    Returns:
        The resolved absolute path.

    Raises:
        FileNotFoundError: If config file does not exist.
    """
    root = canonical_directory(Path.cwd())
    resolved = resolve_path_within_root(
        Path(PRECOMMIT_CONFIG_FILENAME),
        root,
        must_exist=False,
    )
    if not resolved.is_file():
        raise FileNotFoundError(f"{PRECOMMIT_CONFIG_FILENAME} not found")
    return resolved


def _read_config(config_path: Path) -> tuple[Path, list[str]]:
    """Validate path, read .pre-commit-config.yaml, and return lines.

    Args:
        config_path: Path to the .pre-commit-config.yaml file.

    Returns:
        Tuple of (resolved path, list of lines from the file).

    Raises:
        FileNotFoundError: If config file does not exist.
        ValueError: If path contains traversal or targets wrong filename.
    """
    _validate_config_path(config_path)
    resolved = _precommit_config_path()
    return resolved, resolved.read_text(encoding="utf-8").splitlines()


def _write_config(content: str) -> None:
    """Write content to the fixed root .pre-commit-config.yaml file.

    Args:
        content: Full file content to write.

    Raises:
        FileNotFoundError: If config file does not exist.
    """
    with _precommit_config_path().open("w", encoding="utf-8") as stream:
        stream.write(content)


def _rewrite_config_lines(
    lines: list[str],
    expected_revs: Mapping[str, str],
    cutoff: datetime,
    release_fetcher: HookReleaseFetcher,
) -> tuple[list[str], dict[str, str]]:
    """Apply verified hook revision updates to pre-commit config lines.

    Args:
        lines: Original lines from ``.pre-commit-config.yaml``.
        expected_revs: Candidate revisions from ``pyproject.toml``.
        cutoff: Release-age cutoff instant.
        release_fetcher: Callable fetching release metadata from the hook repo.

    Returns:
        Tuple of ``(updated_lines, applied_revs)``.
    """
    updated_lines: list[str] = []
    updated_revs: dict[str, str] = {}
    active: tuple[str, tuple[str, str] | None] | None = None
    for line in lines:
        stripped = line.strip()
        if stripped.startswith(("- repo:", "repo:")):
            updated_lines.append(line)
            tool, repo_slug = _match_managed_repo(stripped)
            active = (tool, repo_slug) if tool is not None else None
        elif stripped.startswith("rev:") and active is not None:
            new_line, applied = _resolve_hook_line(
                line, active, expected_revs, cutoff, release_fetcher
            )
            updated_lines.append(new_line)
            if applied is not None:
                updated_revs[active[0]] = applied
            active = None
        else:
            updated_lines.append(line)
    return updated_lines, updated_revs


def update_config(
    expected_revs: dict[str, str],
    config_path: Path = DEFAULT_CONFIG_PATH,
    *,
    cutoff: datetime | None = None,
    release_fetcher: HookReleaseFetcher | None = None,
) -> dict[str, str]:
    """Update pre-commit config with verified, mature expected revisions.

    Args:
        expected_revs: Dictionary mapping tool names to expected revision strings.
        config_path: Path to the .pre-commit-config.yaml file.
        cutoff: Optional release-age cutoff instant. Defaults to ``release_cutoff()``.
        release_fetcher: Optional callable fetching release metadata from the hook repo.

    Returns:
        Mapping of tool names that actually changed to their newly written revisions.

    Raises:
        FileNotFoundError: If config file does not exist.
        ValueError: If path contains traversal or targets wrong filename.
    """
    _, lines = _read_config(config_path)
    effective_cutoff = cutoff if cutoff is not None else release_cutoff()
    effective_fetcher = release_fetcher if release_fetcher is not None else fetch_github_release
    updated_lines, updated_revs = _rewrite_config_lines(
        lines, expected_revs, effective_cutoff, effective_fetcher
    )
    if updated_lines != lines:
        _write_config("\n".join(updated_lines) + "\n")
    return updated_revs


def main() -> int:
    """Entry point for sync_precommit script.

    Returns:
        Exit code: 0 on success, 1 on failure.
    """
    print("Synchronizing pre-commit hooks with pyproject.toml versions...")
    try:
        expected_revs = load_versions(DEFAULT_PYPROJECT_PATH)
        updated = update_config(expected_revs, DEFAULT_CONFIG_PATH)
        if updated:
            print(f"Updated hooks: {', '.join(f'{k}={v}' for k, v in updated.items())}")
        else:
            print("Pre-commit hooks already up to date (or held by release-age policy)")
        return 0
    except Exception as exc:
        print(f"Failed to synchronize pre-commit hooks: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
