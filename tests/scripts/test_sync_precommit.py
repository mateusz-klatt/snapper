"""Tests for pre-commit config synchronizer."""

import io
import json
import urllib.error
from datetime import UTC
from datetime import datetime
from datetime import timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch

import pytest

from scripts.sync_precommit import HookReleaseFetcher
from scripts.sync_precommit import extract_version
from scripts.sync_precommit import fetch_github_release
from scripts.sync_precommit import load_versions
from scripts.sync_precommit import main
from scripts.sync_precommit import parse_github_repo
from scripts.sync_precommit import update_config
from scripts.sync_precommit import verify_hook_release
from snapper.core.json_types import JsonValue

_CONFIG_PATH = Path(".pre-commit-config.yaml")
_CUTOFF = datetime(2026, 12, 14, 12, 0, 0, tzinfo=UTC)
_MATURE_STAMP = "2026-12-10T00:00:00Z"
_YOUNG_STAMP = "2026-12-15T00:00:00Z"


def _release_payload(
    tag: str,
    *,
    published_at: str | None = _MATURE_STAMP,
    draft: bool = False,
    prerelease: bool = False,
) -> dict[str, JsonValue]:
    """Build a GitHub release-by-tag JSON payload for tests."""
    payload: dict[str, JsonValue] = {
        "tag_name": tag,
        "draft": draft,
        "prerelease": prerelease,
    }
    if published_at is not None:
        payload["published_at"] = published_at
    return payload


def _mature_fetcher(owner: str, repo: str, tag: str) -> JsonValue:
    """Return a mature final release payload for any requested hook repo and tag."""
    del owner, repo
    return _release_payload(tag, published_at=_MATURE_STAMP)


def _write_local_config(tmp_path: Path, monkeypatch: pytest.MonkeyPatch, content: str) -> Path:
    """Write the config in the current working directory used by the synchronizer."""
    monkeypatch.chdir(tmp_path)
    config = tmp_path / _CONFIG_PATH
    config.write_text(content, encoding="utf-8")
    return config


class TestExtractVersion:
    """Test suite for ExtractVersion functionality."""

    def test_extracts_from_string(self) -> None:
        """Verify extracts from string.

        Given: A version string with caret prefix "^1.2.3",
        When: extract_version is called with this string,
        Then: Returns the version "1.2.3" without caret.
        """
        result = extract_version("^1.2.3")

        assert result == "1.2.3"

    def test_extracts_from_string_without_caret(self) -> None:
        """Verify extracts from string without caret.

        Given: A plain version string "1.2.3" without any prefix,
        When: extract_version is called with this string,
        Then: Returns the same version string "1.2.3" unchanged.
        """
        result = extract_version("1.2.3")

        assert result == "1.2.3"

    def test_extracts_from_dict_with_version(self) -> None:
        """Verify extracts from dict with version.

        Given: A dict with "version" key containing "^2.0.0",
        When: extract_version is called with this dict,
        Then: Returns the version "2.0.0" extracted from the dict.
        """
        result = extract_version({"version": "^2.0.0"})

        assert result == "2.0.0"

    def test_extracts_from_dict_with_none_version(self) -> None:
        """Verify extracts from dict with none version.

        Given: A dict with "version" key set to None,
        When: extract_version is called with this dict,
        Then: Returns an empty string as fallback.
        """
        result = extract_version({"version": None})

        assert result == ""

    def test_extracts_from_dict_with_int_version(self) -> None:
        """Verify extracts from dict with int version.

        Given: A dict with "version" key containing integer 123,
        When: extract_version is called with this dict,
        Then: Returns the version as string "123".
        """
        result = extract_version({"version": 123})

        assert result == "123"

    def test_adds_prefix_when_not_present(self) -> None:
        """Verify adds prefix when not present.

        Given: A version string "^1.0.0" and prefix="v" parameter,
        When: extract_version is called with these arguments,
        Then: Returns "v1.0.0" with the prefix prepended.
        """
        result = extract_version("^1.0.0", prefix="v")

        assert result == "v1.0.0"

    def test_does_not_duplicate_prefix(self) -> None:
        """Verify does not duplicate prefix.

        Given: A version string "v1.0.0" already having "v" prefix,
        When: extract_version is called with prefix="v",
        Then: Returns "v1.0.0" without duplicating the prefix.
        """
        result = extract_version("v1.0.0", prefix="v")

        assert result == "v1.0.0"

    def test_raises_for_unsupported_format(self) -> None:
        """Verify raises for unsupported format.

        Given: An integer value 123 as version input,
        When: extract_version is called with this unsupported type,
        Then: Raises ValueError with "Unsupported dependency version format".
        """
        with pytest.raises(ValueError, match="Unsupported dependency version format"):
            extract_version(123)

    def test_raises_for_list(self) -> None:
        """Verify raises for list.

        Given: A list [1, 2, 3] as version input,
        When: extract_version is called with this unsupported type,
        Then: Raises ValueError with "Unsupported dependency version format".
        """
        with pytest.raises(ValueError, match="Unsupported dependency version format"):
            extract_version([1, 2, 3])


class TestLoadVersions:
    """Test suite for LoadVersions functionality."""

    def test_loads_versions_from_pyproject(self, tmp_path: Path) -> None:
        """Verify loads versions from pyproject.

        Given: A pyproject.toml with ruff, black, and isort dependencies,
        When: load_versions is called with this file path,
        Then: Returns dict with extracted versions (ruff with "v" prefix).
        """
        pyproject = tmp_path / "pyproject.toml"
        pyproject.write_text("""
[tool.poetry.group.dev.dependencies]
ruff = "^0.1.0"
black = "^23.0.0"
isort = "^5.12.0"
""")

        result = load_versions(pyproject)

        assert result == {
            "ruff": "v0.1.0",
            "black": "23.0.0",
            "isort": "5.12.0",
        }

    def test_loads_versions_with_extras(self, tmp_path: Path) -> None:
        """Verify loads versions with extras.

        Given: A pyproject.toml with black having extras dict format,
        When: load_versions is called with this file path,
        Then: Extracts versions from both string and dict formats.
        """
        pyproject = tmp_path / "pyproject.toml"
        pyproject.write_text("""
[tool.poetry.group.dev.dependencies]
ruff = "^0.2.0"
black = {extras = ["jupyter"], version = "^24.0.0"}
isort = "^5.13.0"
""")

        result = load_versions(pyproject)

        assert result == {
            "ruff": "v0.2.0",
            "black": "24.0.0",
            "isort": "5.13.0",
        }


class TestGitHubReleaseVerification:
    """Cover GitHub URL parsing, release fetching, and cooldown verification."""

    @pytest.mark.parametrize(
        ("url", "expected"),
        [
            ("https://github.com/astral-sh/ruff-pre-commit", ("astral-sh", "ruff-pre-commit")),
            ("https://github.com/psf/black.git", ("psf", "black")),
            ("https://github.com/pycqa/isort/", ("pycqa", "isort")),
            ("https://example.invalid/astral-sh/ruff-pre-commit", None),
        ],
    )
    def test_parse_github_repo(self, url: str, expected: tuple[str, str] | None) -> None:
        """Parse GitHub HTTPS repo slugs and reject non-GitHub URLs.

        Given: A repository URL string from a pre-commit config entry,
        When: parse_github_repo extracts the owner and repository name,
        Then: Returns (owner, repo) for valid GitHub HTTPS URLs and None otherwise.
        """
        assert parse_github_repo(url) == expected

    @pytest.mark.parametrize("token", [None, "ghp_test_token"])
    def test_fetch_github_release_requests_exact_tag_url(
        self, monkeypatch: pytest.MonkeyPatch, token: str | None
    ) -> None:
        """Query GitHub's release-by-tag endpoint with optional bearer auth.

        Given: An optional GH_TOKEN environment variable and a mocked HTTP response,
        When: fetch_github_release requests release metadata for a hook tag,
        Then: Calls the exact GitHub release-by-tag URL and attaches Authorization only if set.
        """
        monkeypatch.delenv("GH_TOKEN", raising=False)
        monkeypatch.delenv("GITHUB_TOKEN", raising=False)
        if token is not None:
            monkeypatch.setenv("GH_TOKEN", token)
        seen_requests: list[Any] = []
        raw_body = json.dumps(_release_payload("v0.17.7")).encode("utf-8")

        def _fake_urlopen(request: Any, timeout: int) -> io.BytesIO:
            assert timeout == 30
            seen_requests.append(request)
            return io.BytesIO(raw_body)

        with patch("urllib.request.urlopen", side_effect=_fake_urlopen):
            payload = fetch_github_release("astral-sh", "ruff-pre-commit", "v0.17.7")

        assert isinstance(payload, dict)
        assert payload["tag_name"] == "v0.17.7"
        assert (
            seen_requests[0].full_url
            == "https://api.github.com/repos/astral-sh/ruff-pre-commit/releases/tags/v0.17.7"
        )
        auth = seen_requests[0].get_header("Authorization")
        assert auth == (f"Bearer {token}" if token is not None else None)

    def test_verify_hook_release_accepts_exact_cutoff_and_rejects_one_second_younger(self) -> None:
        """Enforce the exact cutoff boundary for hook release age.

        Given: Releases published exactly at cutoff and one second after cutoff,
        When: verify_hook_release evaluates each tag against the cutoff,
        Then: The release at cutoff is accepted and the one second younger is rejected.
        """
        at_cutoff = _CUTOFF.strftime("%Y-%m-%dT%H:%M:%SZ")
        after_cutoff = (_CUTOFF + timedelta(seconds=1)).strftime("%Y-%m-%dT%H:%M:%SZ")

        assert (
            verify_hook_release(
                ("astral-sh", "ruff-pre-commit"),
                "v0.17.7",
                _CUTOFF,
                lambda _o, _r, tag: _release_payload(tag, published_at=at_cutoff),
            )
            is None
        )
        reason = verify_hook_release(
            ("astral-sh", "ruff-pre-commit"),
            "v0.17.7",
            _CUTOFF,
            lambda _o, _r, tag: _release_payload(tag, published_at=after_cutoff),
        )
        assert reason is not None
        assert "younger" in reason

    @pytest.mark.parametrize(
        ("fetcher", "expected_fragment"),
        [
            (
                lambda _o, _r, _t: (_ for _ in ()).throw(
                    urllib.error.HTTPError("https://api.github.com", 404, "Not Found", {}, None)
                ),
                "missing or unreadable",
            ),
            (
                lambda _o, _r, _t: (_ for _ in ()).throw(ValueError("bad json")),
                "missing or unreadable",
            ),
            (lambda _o, _r, _t: ["not-a-dict"], "unverifiable"),
            (
                lambda _o, _r, tag: _release_payload(tag, draft=True),
                "draft or prerelease",
            ),
            (
                lambda _o, _r, tag: _release_payload(tag, prerelease=True),
                "draft or prerelease",
            ),
            (
                lambda _o, _r, _t: _release_payload("v0.17.6"),
                "tag mismatch",
            ),
            (
                lambda _o, _r, tag: _release_payload(tag, published_at=None),
                "publication date cannot be verified",
            ),
            (
                lambda _o, _r, tag: _release_payload(tag, published_at="not-a-date"),
                "publication date cannot be verified",
            ),
        ],
    )
    def test_verify_hook_release_fails_closed_on_invalid_or_missing_metadata(
        self,
        fetcher: HookReleaseFetcher,
        expected_fragment: str,
    ) -> None:
        """Fail closed whenever a hook tag release cannot be positively verified.

        Given: A missing tag, invalid JSON, draft, prerelease, tag mismatch, or missing date,
        When: verify_hook_release inspects the hook repository response,
        Then: Returns a refusal reason matching the exact failure condition.
        """
        reason = verify_hook_release(("psf", "black"), "26.12.0", _CUTOFF, fetcher)
        assert reason is not None
        assert expected_fragment in reason


class TestUpdateConfig:
    """Test suite for UpdateConfig functionality."""

    def test_updates_ruff_revision(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify updates ruff revision after verifying the ruff-pre-commit repo release.

        Given: A pre-commit config with ruff-pre-commit repo at v0.0.1 and mature tag v0.5.0,
        When: update_config is called with ruff version v0.5.0,
        Then: The hook repo itself is queried and the config updates to rev: v0.5.0.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.0.1
    hooks:
      - id: ruff
""",
        )
        queried: list[tuple[str, str, str]] = []

        def _recording_fetcher(owner: str, repo: str, tag: str) -> JsonValue:
            queried.append((owner, repo, tag))
            return _release_payload(tag, published_at=_MATURE_STAMP)

        updated = update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_recording_fetcher,
        )

        assert queried == [("astral-sh", "ruff-pre-commit", "v0.5.0")]
        assert updated == {"ruff": "v0.5.0"}
        assert "rev: v0.5.0" in config.read_text()

    def test_updates_black_revision(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify updates black revision.

        Given: A pre-commit config with psf/black repo at rev 23.0.0 and mature tag 24.0.0,
        When: update_config is called with black version 24.0.0,
        Then: The config file is updated to rev: 24.0.0.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/psf/black
    rev: 23.0.0
    hooks:
      - id: black
""",
        )

        update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mature_fetcher,
        )

        assert "rev: 24.0.0" in config.read_text()

    def test_updates_isort_revision(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify updates isort revision.

        Given: A pre-commit config with pycqa/isort repo at rev 5.12.0 and mature tag 5.13.0,
        When: update_config is called with isort version 5.13.0,
        Then: The config file is updated to rev: 5.13.0.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/pycqa/isort
    rev: 5.12.0
    hooks:
      - id: isort
""",
        )

        update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mature_fetcher,
        )

        assert "rev: 5.13.0" in config.read_text()

    def test_keeps_existing_revs_for_young_missing_and_unverifiable_hook_tags(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Keep existing hook revs when candidate tags are young, missing, or undated.

        Given: A pre-commit config with ruff, black, and isort where ruff's candidate tag
            is too young, black's tag is missing (404), and isort's tag has no published_at,
        When: update_config runs against the shared cooldown cutoff,
        Then: All three hooks keep their existing revisions and the file stays unchanged.
        """
        original = """repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.17.6
    hooks:
      - id: ruff
  - repo: https://github.com/psf/black
    rev: 26.11.0
    hooks:
      - id: black
  - repo: https://github.com/pycqa/isort
    rev: 9.0.1
    hooks:
      - id: isort
"""
        config = _write_local_config(tmp_path, monkeypatch, original)

        def _mixed_fetcher(owner: str, repo: str, tag: str) -> JsonValue:
            if (owner, repo) == ("astral-sh", "ruff-pre-commit"):
                return _release_payload(tag, published_at=_YOUNG_STAMP)
            if (owner, repo) == ("psf", "black"):
                raise urllib.error.HTTPError("https://api.github.com", 404, "Not Found", {}, None)
            return _release_payload(tag, published_at=None)

        updated = update_config(
            {"ruff": "v0.17.7", "black": "26.12.0", "isort": "9.0.2"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mixed_fetcher,
        )

        assert updated == {}
        assert config.read_text(encoding="utf-8") == original
        output = capsys.readouterr().out
        assert "younger than 2 days" in output
        assert "missing or unreadable" in output
        assert "publication date cannot be verified" in output

    def test_keeps_older_non_github_and_already_current_pins_stable_on_repeat(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        capsys: pytest.CaptureFixture[str],
    ) -> None:
        """Preserve older candidates, non-GitHub URLs, and already-current pins across runs.

        Given: Ruff pinned ahead of pyproject, black on a non-GitHub URL, and isort pinned
            at an older SHA ready to move to a mature tag,
        When: update_config runs twice in a row with the same inputs,
        Then: Ruff and black stay unchanged, isort updates once on run 1, and run 2 makes
            zero network lookups and leaves the file byte-identical.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.17.8
    hooks:
      - id: ruff
  - repo: https://mirror.example.invalid/psf/black
    rev: 26.11.0
    hooks:
      - id: black
  - repo: https://github.com/pycqa/isort
    rev: deadbeef
    hooks:
      - id: isort
""",
        )
        calls: list[tuple[str, str, str]] = []

        def _counting_fetcher(owner: str, repo: str, tag: str) -> JsonValue:
            calls.append((owner, repo, tag))
            return _release_payload(tag, published_at=_MATURE_STAMP)

        revs = {"ruff": "v0.17.7", "black": "26.12.0", "isort": "9.0.2"}
        first = update_config(revs, _CONFIG_PATH, cutoff=_CUTOFF, release_fetcher=_counting_fetcher)
        after_first = config.read_text(encoding="utf-8")
        second = update_config(
            revs, _CONFIG_PATH, cutoff=_CUTOFF, release_fetcher=_counting_fetcher
        )

        assert first == {"isort": "9.0.2"}
        assert second == {}
        assert calls == [("pycqa", "isort", "9.0.2")]
        assert "rev: v0.17.8" in after_first
        assert "rev: 26.11.0" in after_first
        assert "rev: 9.0.2" in after_first
        assert config.read_text(encoding="utf-8") == after_first
        output = capsys.readouterr().out
        assert "not newer" in output
        assert "non-GitHub" in output

    def test_preserves_indentation(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify preserves indentation.

        Given: A pre-commit config with 4-space indented rev line and mature tag,
        When: update_config updates the ruff revision,
        Then: The indentation "    rev: v0.5.0" is preserved.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.0.1
    hooks:
      - id: ruff
""",
        )

        update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mature_fetcher,
        )

        assert "    rev: v0.5.0" in config.read_text()

    def test_ignores_unknown_repos(self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
        """Verify ignores unknown repos.

        Given: A pre-commit config with pre-commit-hooks repo (not in mapping),
        When: update_config is called with version mappings,
        Then: The unknown repo's rev v4.0.0 remains unchanged.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  - repo: https://github.com/pre-commit/pre-commit-hooks
    rev: v4.0.0
    hooks:
      - id: trailing-whitespace
""",
        )

        update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mature_fetcher,
        )

        assert "rev: v4.0.0" in config.read_text()

    def test_raises_for_missing_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify raises for missing config.

        Given: A path to a non-existent .pre-commit-config.yaml file,
        When: update_config is called with this path,
        Then: Raises FileNotFoundError with config file not found message.
        """
        monkeypatch.chdir(tmp_path)

        with pytest.raises(FileNotFoundError, match=".pre-commit-config.yaml not found"):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                _CONFIG_PATH,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_raises_for_symlinked_config(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """The fixed root config target cannot be redirected through a symlink.

        Given: A root .pre-commit-config.yaml reported as a symlink,
        When: update_config attempts to read it,
        Then: Raises ValueError rejecting symlinks.
        """
        config = _write_local_config(tmp_path, monkeypatch, "repos: []\n")

        def fake_is_symlink(path: Path) -> bool:
            """Report only the root config as a symlink."""
            return path == config

        with (
            patch.object(Path, "is_symlink", fake_is_symlink),
            pytest.raises(ValueError, match="must not contain symlinks"),
        ):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                _CONFIG_PATH,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_raises_for_path_traversal(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify raises for path with traversal components.

        Given: A config path containing '..' components,
        When: update_config is called with this path,
        Then: Raises ValueError indicating path traversal.
        """
        monkeypatch.chdir(tmp_path)
        config = Path("..") / ".pre-commit-config.yaml"

        with pytest.raises(ValueError, match="must not contain"):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                config,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_raises_for_nested_config_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify raises for config outside current directory root.

        Given: A config path in a nested directory under the current working directory,
        When: update_config is called with this path,
        Then: Raises ValueError indicating the config must stay in the current directory.
        """
        monkeypatch.chdir(tmp_path)
        config = Path("nested") / ".pre-commit-config.yaml"

        with pytest.raises(ValueError, match="must stay in current working directory"):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                config,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_raises_for_absolute_config_path(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify raises for absolute config path.

        Given: An absolute path to a .pre-commit-config.yaml file,
        When: update_config is called with this path,
        Then: Raises ValueError indicating the config must stay in the current directory.
        """
        monkeypatch.chdir(tmp_path)
        config = tmp_path / ".pre-commit-config.yaml"

        with pytest.raises(ValueError, match="must stay in current working directory"):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                config,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_raises_for_wrong_filename(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify raises for wrong target filename.

        Given: A config path that does not target .pre-commit-config.yaml,
        When: update_config is called with this path,
        Then: Raises ValueError indicating wrong filename.
        """
        monkeypatch.chdir(tmp_path)
        config = Path("other.yaml")

        with pytest.raises(ValueError, match="must target .pre-commit-config.yaml"):
            update_config(
                {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
                config,
                cutoff=_CUTOFF,
                release_fetcher=_mature_fetcher,
            )

    def test_handles_repo_without_dash(
        self, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify handles repo without dash.

        Given: A pre-commit config with repo line without list dash and mature tag,
        When: update_config is called with version mappings,
        Then: Updates the rev to v0.5.0 cleanly.
        """
        config = _write_local_config(
            tmp_path,
            monkeypatch,
            """repos:
  repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.0.1
""",
        )

        update_config(
            {"ruff": "v0.5.0", "black": "24.0.0", "isort": "5.13.0"},
            _CONFIG_PATH,
            cutoff=_CUTOFF,
            release_fetcher=_mature_fetcher,
        )

        assert "rev: v0.5.0" in config.read_text()


class TestMain:
    """Test suite for Main functionality."""

    def test_successful_sync_and_stable_repeat(
        self,
        tmp_path: Path,
        capsys: pytest.CaptureFixture[str],
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        """Verify successful sync on first run and no-op stability on repeated run.

        Given: Valid pyproject.toml and pre-commit config with outdated ruff and mature tag,
        When: main runs twice against the same workspace,
        Then: First run updates ruff to v0.5.0 and prints Updated hooks; second run keeps
            v0.5.0 unchanged and prints already up to date.
        """
        pyproject = tmp_path / "pyproject.toml"
        pyproject.write_text("""
[tool.poetry.group.dev.dependencies]
ruff = "^0.5.0"
black = "^24.0.0"
isort = "^5.13.0"
""")
        config = tmp_path / ".pre-commit-config.yaml"
        config.write_text("""repos:
  - repo: https://github.com/astral-sh/ruff-pre-commit
    rev: v0.0.1
    hooks:
      - id: ruff
""")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr("scripts.sync_precommit.DEFAULT_PYPROJECT_PATH", Path("pyproject.toml"))
        monkeypatch.setattr("scripts.sync_precommit.DEFAULT_CONFIG_PATH", _CONFIG_PATH)

        with patch("scripts.sync_precommit.fetch_github_release", side_effect=_mature_fetcher):
            first = main()
            first_out = capsys.readouterr().out
            second = main()
            second_out = capsys.readouterr().out

        assert first == 0
        assert second == 0
        assert "Updated hooks: ruff=v0.5.0" in first_out
        assert "already up to date" in second_out
        assert "rev: v0.5.0" in config.read_text()

    def test_raises_on_error(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Verify returns error code on invalid TOML.

        Given: A pyproject.toml with invalid TOML syntax,
        When: main is called attempting to parse this file,
        Then: Returns exit code 1 and prints failure message to stderr.
        """
        pyproject = tmp_path / "pyproject.toml"
        pyproject.write_text("invalid toml [[[")
        config = tmp_path / ".pre-commit-config.yaml"
        config.write_text("repos: []")
        monkeypatch.chdir(tmp_path)
        monkeypatch.setattr("scripts.sync_precommit.DEFAULT_PYPROJECT_PATH", Path("pyproject.toml"))
        monkeypatch.setattr("scripts.sync_precommit.DEFAULT_CONFIG_PATH", _CONFIG_PATH)

        result = main()

        assert result == 1
        captured = capsys.readouterr()
        assert "Failed to synchronize" in captured.err
