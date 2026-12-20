"""Refresh GitHub Actions versions across all workflow files in the workspace.

Walks ``<root>/.github/workflows/*.yml`` for the parent repo plus the
``android``, ``frontend``, ``ios``, ``integrations/snapper-mcp``, and
``integrations/snapper-delegate`` submodules, and bumps each
``uses: <owner>/<repo>@<ref>`` reference to the newest release that is at
least ``MIN_RELEASE_AGE_DAYS`` old (see ``scripts.release_age``), the same
cooldown Dependabot applies to GitHub Actions. When the newest release is too
young, the newest eligible one is taken instead, so an action is never frozen
because its latest release is recent. A pin is never moved to an older version
than it already names.

Up to ``RELEASE_PAGES`` pages of releases are read, so a run of young releases
cannot hide an older mature one. A major-only pin (``@v6``) moves to a newer
major only when that major's newest final release is itself mature, because the
floating tag resolves to it. A SHA pin moves only when its comment names its
exact version (``# v6.0.2``, anywhere in the comment); a missing, major-only or
minor-only comment cannot prove the new tag is not older, so such a pin stays.
An exact pin, a SHA pin or a full version tag, only ever moves to a full
``major.minor.patch`` tag that is strictly higher. The same version keeps the
pin even when the vendor moved its tag, and a pin never turns into a floating
major. A floating major is adopted only when
it resolves to the same commit as the mature release chosen for it.

Three pinning styles are recognised and preserved:

1. SHA-pinned with optional ``# vX.Y.Z`` comment - the SHA is replaced with
   the commit SHA of the latest release tag, and the trailing version comment
   is updated to the new tag.
2. Major-only tag pin (``@v6``) - bumped only when a newer major exists; minor
   and patch updates are absorbed by the floating major tag itself.
3. Full version tag pin (``@v6.0.2``) - replaced with the latest release tag.

Refs that are neither SHAs nor version-shaped tags (branch names like
``@main`` or custom refs) and ``uses:`` lines pointing at local actions or
Docker images are left untouched. Network access via the ``gh`` CLI is
required; the script aborts if ``gh`` is missing or unauthenticated.
"""

import json
import re
import subprocess
from collections.abc import Iterable
from datetime import datetime
from pathlib import Path
from typing import Final

from scripts.release_age import parse_timestamp
from scripts.release_age import release_cutoff
from snapper.core.json_types import JsonValue
from snapper.infrastructure.security.path_validation import canonical_directory
from snapper.infrastructure.security.path_validation import resolve_path_within_root

WORKFLOW_DIR: Final = ".github/workflows"
SUBPROJECT_DIRS: Final[tuple[str, ...]] = (
    ".",
    "android",
    "frontend",
    "ios",
    "integrations/snapper-mcp",
    "integrations/snapper-delegate",
)

USES_RE: Final = re.compile(
    r"^(?P<lead>\s*-?\s*uses:\s*)"
    r"(?P<owner>[\w.-]+)/(?P<repo>[\w.-]+)"
    r"@(?P<ref>\S+)"
    r"(?P<trailer>.*)$"
)

SHA_RE: Final = re.compile(r"^[0-9a-f]{40}$")
TAG_REF_RE: Final = re.compile(r"^v\d+(\.\d+)*$")
MAJOR_TAG_RE: Final = re.compile(r"^v\d+$")
EXTRACT_MAJOR_RE: Final = re.compile(r"^v(\d+)")
VERSION_KEY_RE: Final = re.compile(r"^v?(\d+(?:\.\d+)*)$")
RELEASES_PAGE_SIZE: Final = 30
RELEASE_PAGES: Final = 3
FULL_VERSION_PARTS: Final = 3


def _gh_api(path: str) -> JsonValue:
    """Run ``gh api <path>`` and return the parsed JSON payload.

    Decode GitHub's UTF-8 response explicitly so release prose is independent
    of the host's default encoding, including legacy Windows code pages.

    Args:
        path: GitHub API path (e.g. ``repos/owner/repo/releases/latest``).

    Returns:
        Parsed JSON value.

    Raises:
        subprocess.CalledProcessError: When the underlying ``gh api`` call
            exits non-zero (most commonly a 404 for missing release/tag).
    """
    result = subprocess.run(
        ["gh", "api", path],
        check=True,
        capture_output=True,
        text=True,
        encoding="utf-8",
    )
    parsed: JsonValue = json.loads(result.stdout)
    return parsed


def ensure_gh_authenticated() -> None:
    """Verify ``gh`` is installed and authenticated, abort with a clear error otherwise.

    Raises:
        SystemExit: When the ``gh`` CLI is not available or not logged in.
    """
    try:
        subprocess.run(
            ["gh", "auth", "status"],
            check=True,
            capture_output=True,
            text=True,
            encoding="utf-8",
        )
    except FileNotFoundError as exc:
        raise SystemExit(
            "gh CLI not found - install from https://cli.github.com/ before running."
        ) from exc
    except subprocess.CalledProcessError as exc:
        raise SystemExit(
            "gh CLI not authenticated - run 'gh auth login' before retrying."
            f"\n{exc.stderr or ''}"
        ) from exc


def version_key(tag: str) -> tuple[int, ...] | None:
    """Return a version-shaped tag as a tuple of release numbers.

    Args:
        tag: A tag such as ``v6.0.2`` or ``6.0.2``.

    Returns:
        The release numbers, or ``None`` when the tag is not version-shaped.
    """
    match = VERSION_KEY_RE.match(tag)
    if match is None:
        return None
    return tuple(int(part) for part in match.group(1).split("."))


def _is_newer(candidate: str, current: str) -> bool:
    """Report whether a candidate tag names a strictly higher version than the current one.

    Versions are compared as zero-padded release tuples, so ``v6.0`` and
    ``6.0.0`` are the same version and neither is newer than the other.

    Args:
        candidate: The tag a refresh would move to.
        current: The tag or version comment the pin names today.

    Returns:
        ``True`` only when both are version-shaped and the candidate is higher.
    """
    candidate_key = version_key(candidate)
    current_key = version_key(current)
    if candidate_key is None or current_key is None:
        return False
    width = max(len(candidate_key), len(current_key))
    padded_candidate = candidate_key + (0,) * (width - len(candidate_key))
    padded_current = current_key + (0,) * (width - len(current_key))
    return padded_candidate > padded_current


def _is_full_successor(candidate: str, current: str) -> bool:
    """Report whether a candidate may replace an exact pin.

    An exact pin, a full version tag or a SHA with its version comment, moves
    only to a full ``major.minor.patch`` tag that is strictly higher. An equal
    version, even one whose tag the vendor moved, keeps the pin, and a
    major-only or minor-only tag would turn it into a floating ref.

    Args:
        candidate: The tag a refresh would move to.
        current: The version the pin names today.

    Returns:
        ``True`` only for a strictly higher full version.
    """
    key = version_key(candidate)
    return key is not None and len(key) >= FULL_VERSION_PARTS and _is_newer(candidate, current)


def _is_final_release(release: dict[str, JsonValue]) -> bool:
    """Report whether a release payload is published, final and not a draft.

    Args:
        release: One element of the GitHub releases list.

    Returns:
        ``True`` for a non-draft, non-prerelease release.
    """
    return release.get("draft") is False and release.get("prerelease") is False


def mature_release_tag(release: JsonValue, cutoff: datetime) -> str | None:
    """Return a release's tag when it is final and published before the cutoff.

    Args:
        release: One element of the GitHub releases list.
        cutoff: Latest publication time an eligible release may have.

    Returns:
        The release's ``tag_name``, or ``None`` when it is not eligible.
    """
    if not isinstance(release, dict) or not _is_final_release(release):
        return None
    tag = release.get("tag_name")
    published = release.get("published_at")
    if not isinstance(tag, str) or not tag or not isinstance(published, str):
        return None
    stamp = parse_timestamp(published)
    if stamp is None or stamp > cutoff:
        return None
    return tag


def _young_majors(releases: list[JsonValue], cutoff: datetime) -> set[int]:
    """Return the majors whose newest final release is younger than the cutoff.

    Args:
        releases: The GitHub releases list.
        cutoff: Latest publication time an eligible release may have.

    Returns:
        Major numbers a floating ``vN`` tag would resolve to a young release for.
    """
    newest: dict[int, tuple[tuple[int, ...], bool]] = {}
    for release in releases:
        if not isinstance(release, dict) or not _is_final_release(release):
            continue
        tag = release.get("tag_name")
        key = version_key(tag) if isinstance(tag, str) else None
        if key is None:
            continue
        if key[0] not in newest or key > newest[key[0]][0]:
            newest[key[0]] = (key, mature_release_tag(release, cutoff) is not None)
    return {major for major, (_, mature) in newest.items() if not mature}


def newest_mature_tag(
    releases: list[JsonValue], cutoff: datetime, *, whole_major: bool = False
) -> str | None:
    """Pick the newest eligible release tag.

    The highest version-shaped tag wins, so a later backport release of an
    older major line never displaces the current one. When no eligible tag is
    version-shaped, the most recently created eligible release wins, matching
    GitHub's own ordering of the releases list. A versioned tag that was
    filtered out is never used as that fallback.

    Args:
        releases: The GitHub releases list, newest first.
        cutoff: Latest publication time an eligible release may have.
        whole_major: Skip every major whose newest final release is young, for
            a floating major pin that would resolve to that release.

    Returns:
        The chosen tag, or ``None`` when no release is eligible.
    """
    tags = [tag for tag in (mature_release_tag(release, cutoff) for release in releases) if tag]
    young = _young_majors(releases, cutoff) if whole_major else set()
    versioned = [
        (key, tag) for tag in tags if (key := version_key(tag)) is not None and key[0] not in young
    ]
    if versioned:
        return max(versioned)[1]
    unversioned = [tag for tag in tags if version_key(tag) is None]
    return unversioned[0] if unversioned else None


def latest_release_tag(owner: str, repo: str, *, whole_major: bool = False) -> str | None:
    """Return the tag of the newest release that is old enough to adopt.

    Reads up to ``RELEASE_PAGES`` pages, stopping at the first page that yields
    a candidate or at a short page.

    Args:
        owner: GitHub repository owner.
        repo: GitHub repository name.
        whole_major: Pick a candidate for a floating major pin; see
            ``newest_mature_tag``.

    Returns:
        Release ``tag_name`` string, or None if the repo has no eligible
        release or the API call failed.
    """
    cutoff = release_cutoff()
    releases: list[JsonValue] = []
    for page in range(1, RELEASE_PAGES + 1):
        try:
            data = _gh_api(
                f"repos/{owner}/{repo}/releases?per_page={RELEASES_PAGE_SIZE}&page={page}"
            )
        except subprocess.CalledProcessError:
            break
        if not isinstance(data, list):
            break
        releases.extend(data)
        tag = newest_mature_tag(releases, cutoff, whole_major=whole_major)
        if tag is not None or len(data) < RELEASES_PAGE_SIZE:
            return tag
    return None


def resolve_tag_to_sha(owner: str, repo: str, tag: str) -> str | None:
    """Return the commit SHA backing a release tag, or None if not resolvable.

    Args:
        owner: GitHub repository owner.
        repo: GitHub repository name.
        tag: Tag name to resolve to its underlying commit.

    Returns:
        40-character commit SHA, or None when the tag cannot be resolved.
    """
    try:
        data = _gh_api(f"repos/{owner}/{repo}/commits/{tag}")
    except subprocess.CalledProcessError:
        return None
    if not isinstance(data, dict):
        return None
    sha = data.get("sha")
    if not isinstance(sha, str) or not sha:
        return None
    return sha


def find_workflow_files(roots: Iterable[Path]) -> list[Path]:
    """Return all workflow files under each root's ``.github/workflows`` directory.

    Args:
        roots: Repository roots whose workflow directories should be scanned.

    Returns:
        Sorted list of ``*.yml`` / ``*.yaml`` workflow files.
    """
    files: list[Path] = []
    for root in roots:
        if not root.is_dir():
            continue
        safe_root = canonical_directory(root)
        workflow_candidate = safe_root / WORKFLOW_DIR
        if not workflow_candidate.exists():
            continue
        wf_dir = resolve_path_within_root(
            workflow_candidate,
            safe_root,
            must_exist=True,
        )
        if not wf_dir.is_dir():
            continue
        for path in sorted(wf_dir.iterdir()):
            if path.is_file() and path.suffix in (".yml", ".yaml"):
                files.append(
                    resolve_path_within_root(
                        path,
                        wf_dir,
                        must_exist=True,
                    )
                )
    return files


def compute_new_tag_ref(current_ref: str, latest_tag: str) -> str | None:
    """Decide the replacement ref for tag-style pins.

    Args:
        current_ref: Existing ref string from the ``uses:`` line.
        latest_tag: Latest release tag for the action repo.

    Returns:
        Replacement ref string, or None when no change is needed. A major
        pin moves only to a higher major; a full tag only to a strictly higher
        full version.
    """
    if MAJOR_TAG_RE.match(current_ref):
        major_match = EXTRACT_MAJOR_RE.match(latest_tag)
        if major_match is None:
            return None
        new_major = f"v{major_match.group(1)}"
        if not _is_newer(new_major, current_ref):
            return None
        return new_major
    if not _is_full_successor(latest_tag, current_ref):
        return None
    return latest_tag


def update_trailer_for_sha(trailer: str, latest_tag: str) -> str:
    """Update the trailing ``# vX.Y.Z`` comment on a SHA-pinned ``uses:`` line.

    Args:
        trailer: Trailing portion of the matched line, including any comment.
        latest_tag: New release tag to record in the comment.

    Returns:
        Trailer with the full version the comment names replaced by the new
        tag, every other word kept. A trailer whose comment names no full
        version comes back unchanged.
    """
    recorded = pinned_version(trailer)
    if recorded is None:
        return trailer
    head, _, comment = trailer.partition("#")
    token = re.compile(rf"(?<!\S){re.escape(recorded)}(?!\S)")
    return f"{head}#{token.sub(latest_tag, comment, count=1)}"


def pinned_version(trailer: str) -> str | None:
    """Return the exact version a SHA pin's trailing comment records.

    Args:
        trailer: Trailing portion of the matched line, such as ``" # v6.0.2"``.

    Returns:
        The first comment token naming a full ``major.minor.patch`` version,
        or ``None`` when the comment names none.
    """
    stripped = trailer.strip()
    if not stripped.startswith("#"):
        return None
    for token in stripped[1:].split():
        key = version_key(token)
        if key is not None and len(key) >= FULL_VERSION_PARTS:
            return token
    return None


def sha_replacement(match: re.Match[str], latest_tag: str) -> tuple[str, str] | None:
    """Return the new SHA and trailer for a SHA-pinned ``uses:`` line.

    Args:
        match: The ``USES_RE`` match of the line.
        latest_tag: The release tag the refresh would move to.

    Returns:
        ``(new_sha, new_trailer)``, or ``None`` when the pin stays. It stays
        when its comment names no exact version, when the tag is not a
        strictly higher full version, when the tag cannot be resolved, or when
        the SHA would not change.
    """
    trailer = match.group("trailer")
    recorded = pinned_version(trailer)
    if recorded is None:
        print(
            f"Leaving {match.group('owner')}/{match.group('repo')}@{match.group('ref')}: "
            "no full version comment to compare against"
        )
        return None
    if not _is_full_successor(latest_tag, recorded):
        return None
    new_sha = resolve_tag_to_sha(match.group("owner"), match.group("repo"), latest_tag)
    if new_sha is None or new_sha == match.group("ref"):
        return None
    return new_sha, update_trailer_for_sha(trailer, latest_tag)


def alias_matches_release(owner: str, repo: str, alias: str, release_tag: str) -> bool:
    """Report whether a floating major tag points at the chosen mature release.

    Args:
        owner: GitHub repository owner.
        repo: GitHub repository name.
        alias: The floating major tag, such as ``v7``.
        release_tag: The mature release chosen for it, such as ``v7.0.0``.

    Returns:
        ``True`` only when both tags resolve to the same commit.
    """
    alias_sha = resolve_tag_to_sha(owner, repo, alias)
    if alias_sha is not None and alias_sha == resolve_tag_to_sha(owner, repo, release_tag):
        return True
    print(f"Leaving {owner}/{repo}: {alias} does not point at {release_tag}")
    return False


def tag_replacement(match: re.Match[str], latest_tag: str) -> tuple[str, str] | None:
    """Return the new ref and trailer for a tag-pinned ``uses:`` line.

    Args:
        match: The ``USES_RE`` match of the line.
        latest_tag: The release tag the refresh would move to.

    Returns:
        ``(new_ref, trailer)``, or ``None`` when the pin stays.
    """
    current_ref = match.group("ref")
    candidate = compute_new_tag_ref(current_ref, latest_tag)
    if candidate is None:
        return None
    if MAJOR_TAG_RE.match(current_ref) and not alias_matches_release(
        match.group("owner"), match.group("repo"), candidate, latest_tag
    ):
        return None
    return candidate, match.group("trailer")


def process_line(line: str) -> tuple[str, bool]:
    """Process one workflow line and return ``(new_line, changed)``.

    Args:
        line: Raw workflow line, with or without trailing newline.

    Returns:
        Tuple of the (possibly rewritten) line and a flag indicating whether
        the line was modified.
    """
    stripped = line.rstrip("\n")
    match = USES_RE.match(stripped)
    if match is None:
        return line, False
    owner = match.group("owner")
    repo = match.group("repo")
    current_ref = match.group("ref")
    is_sha = bool(SHA_RE.match(current_ref))
    is_tag = bool(TAG_REF_RE.match(current_ref))
    if not (is_sha or is_tag):
        return line, False

    latest_tag = latest_release_tag(owner, repo, whole_major=bool(MAJOR_TAG_RE.match(current_ref)))
    if latest_tag is None:
        return line, False

    if is_sha:
        replacement = sha_replacement(match, latest_tag)
    else:
        replacement = tag_replacement(match, latest_tag)
    if replacement is None:
        return line, False
    new_ref, new_trailer = replacement

    new_line = f"{match.group('lead')}{owner}/{repo}@{new_ref}{new_trailer}"
    if line.endswith("\n"):
        new_line += "\n"
    return new_line, True


def refresh_workflow_file(path: Path, workspace_root: Path) -> int:
    """Refresh a single workflow file in place.

    Args:
        path: Workflow file to scan and rewrite.
        workspace_root: Canonical workspace directory bounding the rewrite.

    Returns:
        Number of ``uses:`` lines bumped.
    """
    safe_path = resolve_path_within_root(
        path,
        workspace_root,
        must_exist=True,
    )
    if not safe_path.is_file() or safe_path.suffix not in (".yml", ".yaml"):
        raise ValueError(f"workflow path is not a YAML file: {path}")
    text = safe_path.read_text(encoding="utf-8")
    lines = text.splitlines(keepends=True)
    new_lines: list[str] = []
    changed_count = 0
    for line in lines:
        new_line, changed = process_line(line)
        if changed:
            changed_count += 1
            print(f"  {safe_path}: {line.strip()} -> {new_line.strip()}")
        new_lines.append(new_line)
    if changed_count > 0:
        with safe_path.open("w", encoding="utf-8") as stream:
            stream.write("".join(new_lines))
    return changed_count


def refresh_github_actions(root: Path | None = None) -> int:
    """Walk all configured subprojects and bump every action reference in place.

    Args:
        root: Project root directory. Defaults to the parent of the script
            directory.

    Returns:
        Total number of references bumped across all workflow files.
    """
    if root is None:
        root = Path(__file__).parent.parent
    safe_root = canonical_directory(root)
    ensure_gh_authenticated()

    sub_roots = [safe_root / d for d in SUBPROJECT_DIRS]
    files = find_workflow_files(sub_roots)
    print(f"Scanning {len(files)} workflow file(s) across {len(SUBPROJECT_DIRS)} project(s)...")
    total = 0
    for path in files:
        total += refresh_workflow_file(path, safe_root)
    print(f"GitHub Actions refresh complete - bumped {total} reference(s).")
    return total


def main() -> int:
    """CLI entry point.

    Returns:
        Process exit code, always 0 on success.
    """
    refresh_github_actions()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
