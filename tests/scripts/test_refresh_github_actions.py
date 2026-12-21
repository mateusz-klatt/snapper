"""Tests for the GitHub Actions refresh script."""

import subprocess
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Final
from unittest.mock import patch

import pytest

from scripts.refresh_github_actions import USES_RE
from scripts.refresh_github_actions import _gh_api
from scripts.refresh_github_actions import _is_newer
from scripts.refresh_github_actions import compute_new_tag_ref
from scripts.refresh_github_actions import ensure_gh_authenticated
from scripts.refresh_github_actions import find_workflow_files
from scripts.refresh_github_actions import latest_release_tag
from scripts.refresh_github_actions import main
from scripts.refresh_github_actions import mature_release_tag
from scripts.refresh_github_actions import newest_mature_tag
from scripts.refresh_github_actions import pinned_version
from scripts.refresh_github_actions import process_line
from scripts.refresh_github_actions import refresh_github_actions
from scripts.refresh_github_actions import refresh_workflow_file
from scripts.refresh_github_actions import resolve_tag_to_sha
from scripts.refresh_github_actions import sha_replacement
from scripts.refresh_github_actions import update_trailer_for_sha
from scripts.refresh_github_actions import version_key
from scripts.release_age import MIN_RELEASE_AGE_DAYS
from snapper.core.json_types import JsonValue

_NOW: Final = datetime(2026, 12, 15, 21, 0, tzinfo=UTC)
_CUTOFF: Final = _NOW - timedelta(days=MIN_RELEASE_AGE_DAYS)


def _release(
    tag: str, age_days: float, *, draft: bool = False, prerelease: bool = False
) -> JsonValue:
    """Build one GitHub releases-list entry.

    Args:
        tag: The release tag.
        age_days: Days between publication and the fixed test clock.
        draft: Whether the release is a draft.
        prerelease: Whether the release is a prerelease.

    Returns:
        A releases-list entry as the GitHub API returns it.
    """
    published = (_NOW - timedelta(days=age_days)).strftime("%Y-%m-%dT%H:%M:%SZ")
    return {"tag_name": tag, "published_at": published, "draft": draft, "prerelease": prerelease}


class TestEnsureGhAuthenticated:
    """Test suite for the gh CLI pre-flight check."""

    def test_passes_when_gh_returns_zero(self) -> None:
        """Verify ensure_gh_authenticated is a no-op when ``gh auth status`` succeeds.

        Given: gh auth status exits with code 0,
        When: ensure_gh_authenticated is called,
        Then: It returns silently without raising.
        """
        with patch("scripts.refresh_github_actions.subprocess.run") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess([], 0, stdout="", stderr="")

            ensure_gh_authenticated()

            mock_run.assert_called_once_with(
                ["gh", "auth", "status"],
                check=True,
                capture_output=True,
                text=True,
                encoding="utf-8",
            )

    def test_aborts_with_install_hint_when_gh_missing(self) -> None:
        """Verify ensure_gh_authenticated points at the gh install page on FileNotFoundError.

        Given: gh CLI is not on PATH (subprocess raises FileNotFoundError),
        When: ensure_gh_authenticated is called,
        Then: SystemExit is raised with an install hint.
        """
        with patch(
            "scripts.refresh_github_actions.subprocess.run", side_effect=FileNotFoundError()
        ):
            with pytest.raises(SystemExit) as excinfo:
                ensure_gh_authenticated()

            assert "gh CLI not found" in str(excinfo.value)

    def test_aborts_with_login_hint_when_gh_unauthenticated(self) -> None:
        """Verify ensure_gh_authenticated points at ``gh auth login`` on auth failure.

        Given: gh auth status exits non-zero,
        When: ensure_gh_authenticated is called,
        Then: SystemExit is raised with a login hint and propagates stderr.
        """
        error = subprocess.CalledProcessError(1, ["gh", "auth", "status"])
        error.stderr = "You are not logged into any GitHub hosts.\n"
        with patch("scripts.refresh_github_actions.subprocess.run", side_effect=error):
            with pytest.raises(SystemExit) as excinfo:
                ensure_gh_authenticated()

            assert "gh auth login" in str(excinfo.value)
            assert "not logged into" in str(excinfo.value)


class TestLatestReleaseTag:
    """Test suite for latest_release_tag."""

    def test_returns_the_newest_release_old_enough(self) -> None:
        """Verify latest_release_tag skips a release published inside the window.

        Given: gh api lists a release published hours ago and one published a week ago,
        When: latest_release_tag is called,
        Then: The week-old tag is returned, and the releases list is requested.
        """
        releases = [_release("v6.0.4", 0.2), _release("v6.0.3", 7)]
        with (
            patch("scripts.refresh_github_actions._gh_api", return_value=releases) as api,
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout") == "v6.0.3"
        api.assert_called_once_with("repos/actions/checkout/releases?per_page=30&page=1")

    def test_returns_none_on_api_failure(self) -> None:
        """Verify latest_release_tag returns None when the API call fails.

        Given: gh api raises CalledProcessError (e.g. 404 for a missing repo),
        When: latest_release_tag is called,
        Then: None is returned.
        """
        with patch(
            "scripts.refresh_github_actions._gh_api",
            side_effect=subprocess.CalledProcessError(1, ["gh"]),
        ):
            assert latest_release_tag("actions", "checkout") is None

    def test_returns_none_when_response_is_not_a_list(self) -> None:
        """Verify latest_release_tag returns None when the API returns a non-list payload.

        Given: gh api returns a JSON object instead of the releases list,
        When: latest_release_tag is called,
        Then: None is returned.
        """
        with patch("scripts.refresh_github_actions._gh_api", return_value={"tag_name": "v6.0.3"}):
            assert latest_release_tag("actions", "checkout") is None


class TestMatureReleaseTag:
    """Test suite for deciding whether one release may be adopted."""

    def test_final_release_older_than_the_window_is_eligible(self) -> None:
        """Verify a published final release older than the window yields its tag.

        Given: A non-draft, non-prerelease release published a week ago,
        When: mature_release_tag is called,
        Then: Its tag is returned.
        """
        assert mature_release_tag(_release("v6.0.3", 7), _CUTOFF) == "v6.0.3"

    @pytest.mark.parametrize(
        "release",
        [
            pytest.param(_release("v6.0.4", 0.5), id="too_young"),
            pytest.param(_release("v6.0.4", 7, draft=True), id="draft"),
            pytest.param(_release("v7.0.0-rc.1", 7, prerelease=True), id="prerelease"),
            pytest.param(
                {"tag_name": "v6.0.4", "published_at": None, "draft": False, "prerelease": False},
                id="unpublished",
            ),
            pytest.param(
                {
                    "tag_name": "",
                    "published_at": "2026-12-01T00:00:00Z",
                    "draft": False,
                    "prerelease": False,
                },
                id="empty_tag",
            ),
            pytest.param(
                {
                    "tag_name": 6,
                    "published_at": "2026-12-01T00:00:00Z",
                    "draft": False,
                    "prerelease": False,
                },
                id="tag_not_string",
            ),
            pytest.param(
                {"tag_name": "v6", "published_at": "soon", "draft": False, "prerelease": False},
                id="bad_timestamp",
            ),
            pytest.param(
                {"tag_name": "v6", "published_at": "2026-12-01T00:00:00Z"}, id="flags_missing"
            ),
            pytest.param("not-a-release", id="not_an_object"),
        ],
    )
    def test_ineligible_releases_yield_none(self, release: JsonValue) -> None:
        """Verify young, draft, prerelease and malformed releases are never adopted.

        Given: A release that is too young, unfinished or malformed,
        When: mature_release_tag is called,
        Then: None is returned.
        """
        assert mature_release_tag(release, _CUTOFF) is None


class TestNewestMatureTag:
    """Test suite for choosing among eligible releases."""

    def test_falls_back_past_a_young_latest_release(self) -> None:
        """Verify a young latest release falls back to the newest mature one, never freezing.

        Given: v6.1.0 published hours ago and v6.0.5 and v6.0.2 published earlier,
        When: newest_mature_tag is called,
        Then: v6.0.5 is chosen.
        """
        releases = [_release("v6.1.0", 0.1), _release("v6.0.5", 4), _release("v6.0.2", 30)]
        assert newest_mature_tag(releases, _CUTOFF) == "v6.0.5"

    def test_highest_version_beats_a_later_backport(self) -> None:
        """Verify a backport published later does not displace the newest line.

        Given: A v5.0.9 backport published after v6.0.1,
        When: newest_mature_tag is called,
        Then: v6.0.1 is chosen.
        """
        releases = [_release("v5.0.9", 3), _release("v6.0.1", 10)]
        assert newest_mature_tag(releases, _CUTOFF) == "v6.0.1"

    def test_unversioned_tags_fall_back_to_list_order(self) -> None:
        """Verify that without version-shaped tags the most recent eligible release wins.

        Given: Two eligible releases with date-style tags,
        When: newest_mature_tag is called,
        Then: The first one in GitHub's newest-first order is chosen.
        """
        releases = [_release("release-2026-12", 3), _release("release-2026-11", 30)]
        assert newest_mature_tag(releases, _CUTOFF) == "release-2026-12"

    def test_no_eligible_release_yields_none(self) -> None:
        """Verify None when every release is inside the window.

        Given: Only releases published within the window,
        When: newest_mature_tag is called,
        Then: None is returned.
        """
        assert newest_mature_tag([_release("v6.0.4", 0.5)], _CUTOFF) is None


class TestVersionKey:
    """Test suite for reading version-shaped tags."""

    def test_reads_tags_with_and_without_prefix(self) -> None:
        """Verify ``v6.0.2`` and ``6.0.2`` read the same, and other tags do not parse.

        Given: Version-shaped and other tags,
        When: version_key is called,
        Then: Release tuples are returned only for version-shaped tags.
        """
        assert version_key("v6.0.2") == (6, 0, 2)
        assert version_key("6.0.2") == (6, 0, 2)
        assert version_key("release-2026-01") is None


class TestPinnedVersion:
    """Test suite for reading the version a SHA pin's comment records."""

    def test_reads_the_first_token_after_the_hash(self) -> None:
        """Verify the recorded version is the first token of the comment.

        Given: Trailers with a version comment, an empty comment and no comment,
        When: pinned_version is called,
        Then: Only the commented version is returned.
        """
        assert pinned_version(" # v6.0.2 pinned") == "v6.0.2"
        assert pinned_version(" # pin 6.1.0") == "6.1.0"
        assert pinned_version(" # v6") is None
        assert pinned_version(" #") is None
        assert pinned_version("") is None


class TestShaReplacement:
    """Test suite for the never-backwards rule on SHA pins."""

    def test_never_moves_a_sha_pin_to_an_older_version(self) -> None:
        """Verify a SHA pin recording a newer version than the chosen tag stays.

        Given: A pin recording v6.0.4, adopted by hand inside the window, and a
            chosen mature tag v6.0.3,
        When: sha_replacement is called,
        Then: None is returned and the tag is never resolved.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # v6.0.4")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "v6.0.3") is None
        resolve.assert_not_called()

    @pytest.mark.parametrize(
        "trailer",
        [
            pytest.param("", id="no_comment"),
            pytest.param(" # v7", id="major_only"),
            pytest.param(" # v7.0", id="minor_only"),
            pytest.param(" # pinned by hand", id="no_version"),
        ],
    )
    def test_leaves_a_sha_pin_without_a_full_version_comment(
        self, trailer: str, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify a SHA pin whose comment does not name its exact version stays.

        Given: A SHA pin whose comment is missing, major-only, minor-only or
            names no version, so a mature v7.0.0 could be older than the pin,
        When: sha_replacement is called,
        Then: None is returned, the tag is never resolved, and the pin is named.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40}{trailer}")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "v7.0.0") is None
        resolve.assert_not_called()
        assert "no full version comment" in capsys.readouterr().out

    def test_reads_a_version_that_is_not_the_first_token(self) -> None:
        """Verify ``# pin v6.1.0`` protects the pin from a downgrade to v6.0.2.

        Given: A SHA pin whose comment names v6.1.0 after other text,
        When: sha_replacement is called with the older v6.0.2,
        Then: None is returned and the tag is never resolved.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # pin v6.1.0")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "v6.0.2") is None
        resolve.assert_not_called()


class TestResolveTagToSha:
    """Test suite for resolve_tag_to_sha."""

    def test_returns_sha_on_success(self) -> None:
        """Verify resolve_tag_to_sha returns the commit SHA from the API.

        Given: gh api returns a commit object with sha,
        When: resolve_tag_to_sha is called,
        Then: The SHA string is returned.
        """
        sha = "de0fac2e4500dabe0009e67214ff5f5447ce83dd"
        with patch("scripts.refresh_github_actions._gh_api", return_value={"sha": sha}):
            assert resolve_tag_to_sha("actions", "checkout", "v6.0.2") == sha

    def test_returns_none_on_api_failure(self) -> None:
        """Verify resolve_tag_to_sha returns None when the API call fails."""
        with patch(
            "scripts.refresh_github_actions._gh_api",
            side_effect=subprocess.CalledProcessError(1, ["gh"]),
        ):
            assert resolve_tag_to_sha("actions", "checkout", "v6.0.2") is None

    def test_returns_none_when_response_is_not_object(self) -> None:
        """Verify resolve_tag_to_sha returns None for non-object responses."""
        with patch("scripts.refresh_github_actions._gh_api", return_value="oops"):
            assert resolve_tag_to_sha("actions", "checkout", "v6") is None

    def test_returns_none_when_sha_missing(self) -> None:
        """Verify resolve_tag_to_sha returns None when the sha key is absent."""
        with patch("scripts.refresh_github_actions._gh_api", return_value={"node_id": "x"}):
            assert resolve_tag_to_sha("actions", "checkout", "v6") is None

    def test_returns_none_when_sha_empty(self) -> None:
        """Verify resolve_tag_to_sha returns None for an empty sha string."""
        with patch("scripts.refresh_github_actions._gh_api", return_value={"sha": ""}):
            assert resolve_tag_to_sha("actions", "checkout", "v6") is None

    def test_returns_none_when_sha_wrong_type(self) -> None:
        """Verify resolve_tag_to_sha rejects non-string sha values."""
        with patch("scripts.refresh_github_actions._gh_api", return_value={"sha": 1}):
            assert resolve_tag_to_sha("actions", "checkout", "v6") is None


class TestGhApi:
    """Test suite for the thin _gh_api wrapper."""

    def test_returns_parsed_json(self) -> None:
        """Verify _gh_api parses the JSON payload returned by ``gh api``.

        Given: gh api stdout contains a JSON object,
        When: _gh_api is invoked,
        Then: The parsed dict is returned.
        """
        with patch("scripts.refresh_github_actions.subprocess.run") as mock_run:
            mock_run.return_value = subprocess.CompletedProcess(
                ["gh", "api", "x"], 0, stdout='{"tag_name": "v1", "body": "Release 🚀"}', stderr=""
            )

            payload = _gh_api("repos/actions/checkout/releases/latest")

            assert payload == {"tag_name": "v1", "body": "Release 🚀"}
            mock_run.assert_called_once_with(
                ["gh", "api", "repos/actions/checkout/releases/latest"],
                check=True,
                capture_output=True,
                text=True,
                encoding="utf-8",
            )


class TestFindWorkflowFiles:
    """Test suite for find_workflow_files."""

    def test_returns_yaml_files_sorted(self, tmp_path: Path) -> None:
        """Verify find_workflow_files returns *.yml/*.yaml files in sorted order.

        Given: A workflows dir with one yml, one yaml, and one txt,
        When: find_workflow_files is called,
        Then: Only yml/yaml entries are returned, sorted by name.
        """
        wf = tmp_path / ".github" / "workflows"
        wf.mkdir(parents=True)
        (wf / "ci.yml").write_text("")
        (wf / "audit.yaml").write_text("")
        (wf / "notes.txt").write_text("")

        result = find_workflow_files([tmp_path])

        assert [p.name for p in result] == ["audit.yaml", "ci.yml"]

    def test_skips_missing_workflows_dir(self, tmp_path: Path) -> None:
        """Verify find_workflow_files silently skips roots without a workflows dir.

        Given: A root path without ``.github/workflows``,
        When: find_workflow_files is called,
        Then: An empty list is returned without raising.
        """
        assert find_workflow_files([tmp_path]) == []

    def test_skips_workflow_path_that_is_not_a_directory(self, tmp_path: Path) -> None:
        """Verify a file cannot masquerade as the workflows directory.

        Given: The canonical ``.github/workflows`` path is a regular file,
        When: Workflow discovery inspects the project root,
        Then: It returns no workflow files.
        """
        github_dir = tmp_path / ".github"
        github_dir.mkdir()
        (github_dir / "workflows").write_text("not a directory", encoding="utf-8")
        assert find_workflow_files([tmp_path]) == []

    def test_skips_subdirectories_inside_workflows(self, tmp_path: Path) -> None:
        """Verify find_workflow_files only returns files (not directories).

        Given: A workflows dir containing a subdirectory named like a yaml file,
        When: find_workflow_files is called,
        Then: The subdirectory is not included.
        """
        wf = tmp_path / ".github" / "workflows"
        wf.mkdir(parents=True)
        (wf / "ci.yml").write_text("")
        (wf / "nested.yaml").mkdir()

        result = find_workflow_files([tmp_path])

        assert [p.name for p in result] == ["ci.yml"]


class TestComputeNewTagRef:
    """Test suite for compute_new_tag_ref."""

    def test_bumps_major_tag_when_newer_major_exists(self) -> None:
        """Verify compute_new_tag_ref proposes the new major when latest is in a newer major."""
        assert compute_new_tag_ref("v6", "v7.1.0") == "v7"

    def test_keeps_major_tag_when_already_at_latest_major(self) -> None:
        """Verify compute_new_tag_ref returns None when major already matches latest."""
        assert compute_new_tag_ref("v6", "v6.0.5") is None

    def test_returns_none_when_latest_tag_is_unparseable(self) -> None:
        """Verify compute_new_tag_ref aborts when latest_tag has no leading version."""
        assert compute_new_tag_ref("v6", "release-2026-01") is None

    def test_replaces_full_tag_when_different(self) -> None:
        """Verify compute_new_tag_ref returns the latest tag for full-version pins."""
        assert compute_new_tag_ref("v6.0.2", "v6.0.5") == "v6.0.5"

    def test_unversioned_latest_tag_never_replaces_a_full_tag(self) -> None:
        """Verify a tag that cannot be ordered never replaces an exact version pin."""
        assert compute_new_tag_ref("v6.0.2", "release-2026-01") is None

    def test_never_moves_a_full_tag_backwards(self) -> None:
        """Verify a full-version pin newer than the chosen tag is kept."""
        assert compute_new_tag_ref("v6.0.5", "v6.0.2") is None

    def test_never_moves_a_major_tag_backwards(self) -> None:
        """Verify a major-only pin newer than the chosen tag's major is kept."""
        assert compute_new_tag_ref("v7", "v6.9.0") is None

    def test_returns_none_when_full_tag_already_latest(self) -> None:
        """Verify compute_new_tag_ref returns None when full tag already matches latest."""
        assert compute_new_tag_ref("v6.0.5", "v6.0.5") is None


class TestUpdateTrailerForSha:
    """Test suite for update_trailer_for_sha."""

    def test_updates_version_comment_with_single_space(self) -> None:
        """Verify the trailing ``# vX.Y.Z`` comment is rewritten when a SHA bumps."""
        assert update_trailer_for_sha(" # v6.0.2", "v6.0.3") == " # v6.0.3"

    def test_preserves_extra_whitespace(self) -> None:
        """Verify update_trailer_for_sha preserves the original spacing before the comment."""
        assert update_trailer_for_sha("  # v8.0.0", "v8.1.0") == "  # v8.1.0"

    def test_preserves_text_after_version_token(self) -> None:
        """Verify text following the replaced version token remains byte-for-byte stable."""
        assert update_trailer_for_sha(" # v6.0.2  pinned", "v6.0.3") == " # v6.0.3  pinned"

    def test_returns_marker_only_comment_unchanged(self) -> None:
        """Verify a comment without a version token is not synthesized."""
        assert update_trailer_for_sha("  #   ", "v6.0.3") == "  #   "

    def test_returns_unchanged_trailer_without_comment(self) -> None:
        """Verify update_trailer_for_sha is a no-op for trailers without a version comment."""
        assert update_trailer_for_sha("", "v6.0.3") == ""


class TestProcessLine:
    """Test suite for process_line covering every supported pinning style."""

    def test_returns_unchanged_for_non_uses_line(self) -> None:
        """Verify process_line ignores lines that do not start with ``uses:``."""
        line = "      run: echo hello\n"
        assert process_line(line) == (line, False)

    def test_returns_unchanged_for_local_action(self) -> None:
        """Verify process_line skips local action references (path-style)."""
        line = "      uses: ./.github/actions/foo\n"
        assert process_line(line) == (line, False)

    def test_returns_unchanged_for_branch_ref(self) -> None:
        """Verify process_line leaves branch-name refs untouched."""
        line = "      uses: actions/checkout@main\n"
        with patch("scripts.refresh_github_actions.latest_release_tag") as mock_tag:
            assert process_line(line) == (line, False)
            mock_tag.assert_not_called()

    def test_returns_unchanged_when_release_lookup_fails(self) -> None:
        """Verify process_line skips bumping when latest_release_tag returns None."""
        line = "      uses: actions/checkout@v6\n"
        with patch("scripts.refresh_github_actions.latest_release_tag", return_value=None):
            assert process_line(line) == (line, False)

    def test_bumps_full_version_tag(self) -> None:
        """Verify process_line bumps a full-version tag and preserves the trailing newline."""
        line = "      uses: actions/checkout@v6.0.2\n"
        with patch("scripts.refresh_github_actions.latest_release_tag", return_value="v6.0.5"):
            new_line, changed = process_line(line)

        assert changed is True
        assert new_line == "      uses: actions/checkout@v6.0.5\n"

    def test_no_change_when_full_version_already_latest(self) -> None:
        """Verify process_line returns unchanged when current full version matches latest."""
        line = "      uses: actions/checkout@v6.0.5\n"
        with patch("scripts.refresh_github_actions.latest_release_tag", return_value="v6.0.5"):
            assert process_line(line) == (line, False)

    def test_bumps_major_only_tag_when_new_major_available(self) -> None:
        """Verify process_line bumps a major-only tag when a newer major is released."""
        line = "      uses: actions/checkout@v6\n"
        with (
            patch("scripts.refresh_github_actions.latest_release_tag", return_value="v7.1.0"),
            patch("scripts.refresh_github_actions.resolve_tag_to_sha", return_value="e" * 40),
        ):
            new_line, changed = process_line(line)

        assert changed is True
        assert new_line == "      uses: actions/checkout@v7\n"

    def test_bumps_sha_pin_and_updates_version_comment(self) -> None:
        """Verify process_line replaces both SHA and version comment for SHA-pinned actions."""
        old_sha = "a" * 40
        new_sha = "b" * 40
        line = f"        uses: actions/checkout@{old_sha} # v6.0.2\n"
        with (
            patch(
                "scripts.refresh_github_actions.latest_release_tag",
                return_value="v6.0.3",
            ),
            patch(
                "scripts.refresh_github_actions.resolve_tag_to_sha",
                return_value=new_sha,
            ),
        ):
            new_line, changed = process_line(line)

        assert changed is True
        assert new_line == f"        uses: actions/checkout@{new_sha} # v6.0.3\n"

    def test_no_change_when_sha_resolution_fails(self) -> None:
        """Verify process_line skips SHA pins when the tag cannot be resolved to a commit."""
        old_sha = "a" * 40
        line = f"        uses: actions/checkout@{old_sha} # v6.0.2\n"
        with (
            patch(
                "scripts.refresh_github_actions.latest_release_tag",
                return_value="v6.0.3",
            ),
            patch("scripts.refresh_github_actions.resolve_tag_to_sha", return_value=None),
        ):
            assert process_line(line) == (line, False)

    def test_no_change_when_sha_already_matches_latest(self) -> None:
        """Verify process_line is a no-op when the latest tag already maps to the current SHA."""
        old_sha = "a" * 40
        line = f"        uses: actions/checkout@{old_sha} # v6.0.3\n"
        with (
            patch(
                "scripts.refresh_github_actions.latest_release_tag",
                return_value="v6.0.3",
            ),
            patch(
                "scripts.refresh_github_actions.resolve_tag_to_sha",
                return_value=old_sha,
            ),
        ):
            assert process_line(line) == (line, False)

    def test_handles_line_without_trailing_newline(self) -> None:
        """Verify process_line preserves the absence of a trailing newline on the input."""
        line = "      uses: actions/checkout@v6.0.2"
        with patch("scripts.refresh_github_actions.latest_release_tag", return_value="v6.0.5"):
            new_line, changed = process_line(line)

        assert changed is True
        assert new_line == "      uses: actions/checkout@v6.0.5"

    def test_no_change_when_major_tag_lookup_returns_unparseable(self) -> None:
        """Verify process_line treats a non-vN.M latest tag as 'no bump' for major pins."""
        line = "      uses: actions/checkout@v6\n"
        with patch(
            "scripts.refresh_github_actions.latest_release_tag",
            return_value="release-2026-01",
        ):
            assert process_line(line) == (line, False)


class TestRefreshWorkflowFile:
    """Test suite for refresh_workflow_file."""

    def test_rewrites_when_any_line_changes(self, tmp_path: Path) -> None:
        """Verify refresh_workflow_file writes the updated content when at least one line changes.

        Given: A workflow file with one tag-pinned ``uses:`` line and one comment,
        When: refresh_workflow_file is called and the latest tag is newer,
        Then: The file is rewritten with the bumped ref and the count is 1.
        """
        wf = tmp_path / "ci.yml"
        wf.write_text(
            "jobs:\n  build:\n    steps:\n      - uses: actions/checkout@v6.0.2\n",
            encoding="utf-8",
        )

        with patch("scripts.refresh_github_actions.latest_release_tag", return_value="v6.0.5"):
            count = refresh_workflow_file(wf, tmp_path)

        assert count == 1
        assert "actions/checkout@v6.0.5" in wf.read_text(encoding="utf-8")

    def test_does_not_rewrite_when_no_changes(self, tmp_path: Path) -> None:
        """Verify refresh_workflow_file leaves a file untouched when nothing bumps.

        Given: A workflow file with a uses-line already at the latest tag,
        When: refresh_workflow_file is called,
        Then: The file's mtime is unchanged and the count is 0.
        """
        wf = tmp_path / "ci.yml"
        original = "jobs:\n  build:\n    steps:\n      - uses: actions/checkout@v6.0.5\n"
        wf.write_text(original, encoding="utf-8")
        original_bytes = wf.read_bytes()

        with patch("scripts.refresh_github_actions.latest_release_tag", return_value="v6.0.5"):
            count = refresh_workflow_file(wf, tmp_path)

        assert count == 0
        assert wf.read_bytes() == original_bytes

    def test_refuses_workflow_outside_workspace(self, tmp_path: Path) -> None:
        """A rewrite target outside the declared workspace is refused."""
        workspace = tmp_path / "workspace"
        workspace.mkdir()
        outside = tmp_path / "ci.yml"
        outside.write_text("uses: actions/checkout@v1\n", encoding="utf-8")
        with pytest.raises(ValueError, match="escapes trusted directory"):
            refresh_workflow_file(outside, workspace)
        assert outside.read_text(encoding="utf-8") == "uses: actions/checkout@v1\n"

    @pytest.mark.parametrize(
        ("name", "is_directory"),
        [("notes.txt", False), ("invalid.yml", True)],
    )
    def test_refuses_non_yaml_file_targets(
        self,
        tmp_path: Path,
        name: str,
        is_directory: bool,
    ) -> None:
        """Verify rewrite targets must be regular YAML files.

        Given: An in-scope path that is either non-YAML or not a regular file,
        When: The workflow refresher validates the target,
        Then: It refuses the rewrite before reading or changing content.
        """
        target = tmp_path / name
        if is_directory:
            target.mkdir()
        else:
            target.write_text("unchanged", encoding="utf-8")
        with pytest.raises(ValueError, match="not a YAML file"):
            refresh_workflow_file(target, tmp_path)


class TestRefreshGithubActions:
    """Test suite for the top-level refresh_github_actions orchestrator."""

    @pytest.mark.parametrize(
        "relative_root",
        [
            ".",
            "android",
            "frontend",
            "ios",
            "integrations/snapper-mcp",
            "integrations/snapper-delegate",
        ],
    )
    def test_walks_files_and_returns_total(self, tmp_path: Path, relative_root: str) -> None:
        """Verify refresh_github_actions walks all roots and aggregates the bump count.

        Given: A parent or submodule root with a workflow containing a bumpable use,
        When: refresh_github_actions is called,
        Then: ensure_gh_authenticated runs, the file is rewritten, total is 1.
        """
        wf_dir = tmp_path / relative_root / ".github" / "workflows"
        wf_dir.mkdir(parents=True)
        ci = wf_dir / "ci.yml"
        ci.write_text(
            "jobs:\n  build:\n    steps:\n      - uses: actions/checkout@v6.0.2\n",
            encoding="utf-8",
        )

        with (
            patch("scripts.refresh_github_actions.ensure_gh_authenticated") as mock_auth,
            patch(
                "scripts.refresh_github_actions.latest_release_tag",
                return_value="v6.0.5",
            ),
        ):
            total = refresh_github_actions(tmp_path)

        mock_auth.assert_called_once_with()
        assert total == 1
        assert "actions/checkout@v6.0.5" in ci.read_text(encoding="utf-8")

    def test_uses_default_root_when_not_provided(self) -> None:
        """Verify refresh_github_actions falls back to the script's parent directory.

        Given: All side-effect helpers are mocked,
        When: refresh_github_actions is called without arguments,
        Then: It executes against the default root and returns 0 bumps.
        """
        with (
            patch("scripts.refresh_github_actions.ensure_gh_authenticated"),
            patch("scripts.refresh_github_actions.find_workflow_files", return_value=[]),
        ):
            total = refresh_github_actions()

        assert total == 0


class TestMain:
    """Test suite for the main entry point."""

    def test_returns_zero(self) -> None:
        """Verify main returns exit code 0 on success.

        Given: refresh_github_actions is mocked,
        When: main is called,
        Then: Exit code 0 is returned.
        """
        with patch("scripts.refresh_github_actions.refresh_github_actions") as mock_refresh:
            mock_refresh.return_value = 0

            assert main() == 0

            mock_refresh.assert_called_once_with()


class TestReleaseAgeRoundTwo:
    """Cover the r2 findings on floating majors and release paging."""

    def test_major_alias_skips_a_major_whose_newest_release_is_young(self) -> None:
        """Verify ``@v6`` does not move to ``@v7`` while v7 points at a young release.

        Given: v7.0.1 published hours ago, a mature v7.0.0, and a mature v6.5.0,
        When: latest_release_tag is asked for a whole-major candidate,
        Then: v6.5.0 is returned, because the floating v7 tag would resolve
            to the young v7.0.1.
        """
        releases = [_release("v7.0.1", 0.2), _release("v7.0.0", 5), _release("v6.5.0", 9)]
        with (
            patch("scripts.refresh_github_actions._gh_api", return_value=releases),
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout", whole_major=True) == "v6.5.0"
            assert latest_release_tag("actions", "checkout") == "v7.0.0"

    def test_major_pins_ask_for_a_whole_major(self) -> None:
        """Verify process_line asks for a whole-major candidate only for ``@vN`` pins.

        Given: A major-only pin and a full-version pin,
        When: process_line looks up their candidates,
        Then: Only the major-only pin asks for a whole major.
        """
        with patch(
            "scripts.refresh_github_actions.latest_release_tag", return_value=None
        ) as lookup:
            process_line("      uses: actions/checkout@v6\n")
            process_line("      uses: actions/checkout@v6.0.2\n")
        assert [recorded.kwargs for recorded in lookup.call_args_list] == [
            {"whole_major": True},
            {"whole_major": False},
        ]

    def test_reads_a_later_page_when_the_first_is_all_young(self) -> None:
        """Verify a full page of young releases does not hide an older mature one.

        Given: A first page of 30 young releases and a second page with a mature one,
        When: latest_release_tag is called,
        Then: The mature tag from the second page is returned.
        """
        first = [_release(f"v6.1.{index}", 0.5) for index in range(30, 0, -1)]
        second = [_release("v6.0.9", 20)]
        with (
            patch("scripts.refresh_github_actions._gh_api", side_effect=[first, second]) as api,
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout") == "v6.0.9"
        assert api.call_args.args[0] == "repos/actions/checkout/releases?per_page=30&page=2"

    def test_stops_after_the_last_page(self) -> None:
        """Verify paging stops at a short page and at the page limit.

        Given: A short page of young releases, and separately three full young pages,
        When: latest_release_tag is called,
        Then: None is returned after one and three requests respectively.
        """
        young_page = [_release(f"v6.1.{index}", 0.5) for index in range(30, 0, -1)]
        with (
            patch("scripts.refresh_github_actions._gh_api", return_value=young_page[:3]) as short,
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout") is None
        assert short.call_count == 1
        with (
            patch("scripts.refresh_github_actions._gh_api", return_value=young_page) as full,
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout") is None
        assert full.call_count == 3

    def test_a_failed_later_page_keeps_what_was_read(self) -> None:
        """Verify a failing second page ends paging without discarding the first.

        Given: A full young first page and a second page that fails,
        When: latest_release_tag is called,
        Then: None is returned without raising.
        """
        young_page = [_release(f"v6.1.{index}", 0.5) for index in range(30, 0, -1)]
        with (
            patch(
                "scripts.refresh_github_actions._gh_api",
                side_effect=[young_page, subprocess.CalledProcessError(1, ["gh"])],
            ),
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout") is None

    def test_whole_major_ignores_unversioned_and_unfinished_releases(self) -> None:
        """Verify drafts, prereleases and odd tags never decide a major's age.

        Given: A young draft v7.1.0, a young prerelease v7.2.0-rc.1, an odd young
            tag, a non-object entry, and a mature v7.0.0,
        When: newest_mature_tag picks a whole-major candidate,
        Then: v7.0.0 is returned.
        """
        releases: list[JsonValue] = [
            _release("v7.1.0", 0.1, draft=True),
            _release("v7.2.0-rc.1", 0.1, prerelease=True),
            _release("nightly", 0.1),
            {"tag_name": 7, "draft": False, "prerelease": False},
            "not-a-release",
            _release("v7.0.0", 6),
            _release("v6.9.0", 3),
        ]
        assert newest_mature_tag(releases, _CUTOFF, whole_major=True) == "v7.0.0"


class TestRoundThreeFindings:
    """Cover the r3 findings: verify the floating major's commit and order exact versions."""

    def test_major_alias_must_point_at_the_chosen_release(
        self, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Verify ``@v6`` moves to ``@v7`` only when ``v7`` is the chosen mature release's commit.

        Given: The mature candidate v7.0.0, while the floating v7 tag points elsewhere,
        When: process_line is called for a ``@v6`` pin,
        Then: The pin stays and the mismatch is printed.
        """
        line = "      uses: actions/checkout@v6\n"
        shas = {"v7": "c" * 40, "v7.0.0": "d" * 40}
        with (
            patch("scripts.refresh_github_actions.latest_release_tag", return_value="v7.0.0"),
            patch(
                "scripts.refresh_github_actions.resolve_tag_to_sha",
                side_effect=lambda owner, repo, tag: shas[tag],
            ),
        ):
            assert process_line(line) == (line, False)
        assert "v7 does not point at v7.0.0" in capsys.readouterr().out

    def test_major_alias_that_matches_is_adopted(self) -> None:
        """Verify ``@v6`` moves to ``@v7`` when ``v7`` and v7.0.0 are the same commit.

        Given: The floating v7 tag and v7.0.0 resolve to one commit,
        When: process_line is called for a ``@v6`` pin,
        Then: The pin becomes ``@v7``.
        """
        with (
            patch("scripts.refresh_github_actions.latest_release_tag", return_value="v7.0.0"),
            patch("scripts.refresh_github_actions.resolve_tag_to_sha", return_value="d" * 40),
        ):
            assert process_line("      uses: actions/checkout@v6\n") == (
                "      uses: actions/checkout@v7\n",
                True,
            )

    def test_unresolvable_major_alias_is_not_adopted(self) -> None:
        """Verify an alias that cannot be resolved is never adopted.

        Given: The floating v7 tag cannot be resolved,
        When: process_line is called for a ``@v6`` pin,
        Then: The pin stays.
        """
        line = "      uses: actions/checkout@v6\n"
        with (
            patch("scripts.refresh_github_actions.latest_release_tag", return_value="v7.0.0"),
            patch("scripts.refresh_github_actions.resolve_tag_to_sha", return_value=None),
        ):
            assert process_line(line) == (line, False)

    def test_sha_pin_never_moves_to_an_unversioned_tag(self) -> None:
        """Verify a SHA pin recording v7.0.1 never moves to a mature ``nightly``.

        Given: A SHA pin commented v7.0.1 and ``nightly`` as the only candidate,
        When: sha_replacement is called,
        Then: None is returned and the tag is never resolved.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # v7.0.1")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "nightly") is None
        resolve.assert_not_called()


class TestGeminiRoundTwoFindings:
    """Cover Gemini's r2 findings: the whole-major fallback and the trailer rewrite."""

    def test_whole_major_never_falls_back_to_a_filtered_out_tag(self) -> None:
        """Verify a page holding only a young major yields no whole-major candidate.

        Given: v7.0.1 published hours ago and a mature v7.0.0, and nothing else,
        When: newest_mature_tag picks a whole-major candidate,
        Then: None is returned, not v7.0.0.
        """
        releases = [_release("v7.0.1", 0.1), _release("v7.0.0", 30)]
        assert newest_mature_tag(releases, _CUTOFF, whole_major=True) is None

    def test_whole_major_reads_on_to_the_next_page(self) -> None:
        """Verify paging continues past a page whose only mature tags are in a young major.

        Given: A full first page of v7 releases led by a young v7.0.30, and v6.5.0 on page 2,
        When: latest_release_tag asks for a whole-major candidate,
        Then: v6.5.0 is returned.
        """
        first = [_release("v7.0.30", 0.1)] + [
            _release(f"v7.0.{index}", 30) for index in range(29, 0, -1)
        ]
        with (
            patch(
                "scripts.refresh_github_actions._gh_api",
                side_effect=[first, [_release("v6.5.0", 60)]],
            ),
            patch("scripts.refresh_github_actions.release_cutoff", return_value=_CUTOFF),
        ):
            assert latest_release_tag("actions", "checkout", whole_major=True) == "v6.5.0"

    def test_unversioned_fallback_skips_versioned_tags(self) -> None:
        """Verify the unversioned fallback never returns a versioned tag it filtered out.

        Given: A young major's mature v7.0.0 and a mature ``nightly``,
        When: newest_mature_tag picks a whole-major candidate,
        Then: ``nightly`` is returned.
        """
        releases = [_release("v7.0.1", 0.1), _release("v7.0.0", 30), _release("nightly", 5)]
        assert newest_mature_tag(releases, _CUTOFF, whole_major=True) == "nightly"

    def test_trailer_rewrites_the_matched_version_token(self) -> None:
        """Verify ``# pin v6.1.0`` becomes ``# pin v6.2.0``, keeping the other words.

        Given: Comments whose version is not the first word,
        When: update_trailer_for_sha records v6.2.0,
        Then: Only the version token changes.
        """
        assert update_trailer_for_sha(" # pin v6.1.0", "v6.2.0") == " # pin v6.2.0"
        assert update_trailer_for_sha("  # v6.1.0 (stable)", "v6.2.0") == "  # v6.2.0 (stable)"

    def test_unorderable_tags_are_never_older(self) -> None:
        """Verify ``_is_newer`` reports False when either tag cannot be ordered."""
        assert _is_newer("nightly", "v1.0.0") is False
        assert _is_newer("v1.0.0", "nightly") is False


class TestRoundFourFindings:
    """Cover the r4 finding: exact pins need a strictly higher full-version successor."""

    def test_sha_pin_keeps_its_commit_when_the_same_version_tag_moves(self) -> None:
        """Verify a SHA pin is never repointed to a moved tag of the same version.

        Given: A SHA pin commented v6.0.3 and a candidate tag v6.0.3 the vendor moved,
        When: sha_replacement is called,
        Then: None is returned and the tag is never resolved.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # v6.0.3")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "v6.0.3") is None
            assert sha_replacement(match, "6.0.3.0") is None
        resolve.assert_not_called()

    def test_sha_pin_moves_to_a_higher_full_version(self) -> None:
        """Verify a SHA pin follows a strictly higher full version.

        Given: A SHA pin commented v6.0.3 and a candidate v6.0.4,
        When: sha_replacement is called,
        Then: The new SHA and comment are returned.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # v6.0.3")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha", return_value="b" * 40):
            assert sha_replacement(match, "v6.0.4") == ("b" * 40, " # v6.0.4")

    def test_sha_pin_never_moves_to_a_major_only_tag(self) -> None:
        """Verify a SHA pin never follows a floating major, even a higher one.

        Given: A SHA pin commented v6.0.3 and a candidate v7,
        When: sha_replacement is called,
        Then: None is returned and the tag is never resolved.
        """
        match = USES_RE.match(f"        uses: actions/checkout@{'a' * 40} # v6.0.3")
        assert match is not None
        with patch("scripts.refresh_github_actions.resolve_tag_to_sha") as resolve:
            assert sha_replacement(match, "v7") is None
        resolve.assert_not_called()

    @pytest.mark.parametrize(
        ("current", "candidate", "expected"),
        [
            pytest.param("v6.0", "v6.0.0", None, id="equal_numeric_alias"),
            pytest.param("v6.0.2", "6.0.2", None, id="equal_without_prefix"),
            pytest.param("v6.0.2", "v7", None, id="higher_major_only"),
            pytest.param("v6.0.2", "v6.1", None, id="higher_minor_only"),
            pytest.param("v6.0.2", "v6.0.3", "v6.0.3", id="higher_full"),
            pytest.param("v6", "v6.0.0", None, id="major_pin_same_major"),
        ],
    )
    def test_full_tags_need_a_strictly_higher_full_version(
        self, current: str, candidate: str, expected: str | None
    ) -> None:
        """Verify a full tag pin moves only to a strictly higher full version.

        Given: A tag pin and a candidate that is equal, major-only, minor-only or higher,
        When: compute_new_tag_ref is called,
        Then: Only the strictly higher full version is adopted.
        """
        assert compute_new_tag_ref(current, candidate) == expected
