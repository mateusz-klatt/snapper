"""Tests for the submodule gitlink sync.

The target exists because squash-merged PRs leave the parent pointing at a
pre-merge commit that lives only on a mirror remote. These tests pin the parsing,
the tree-equality guard that decides whether a mirror may be force-aligned, and
the entry point's reporting — the guard most of all, since force-aligning a
mirror whose content differs would destroy unreviewed work.
"""

from pathlib import Path
from typing import Final
from unittest.mock import MagicMock
from unittest.mock import patch

import pytest

from scripts import sync_submodule_gitlinks as sync
from scripts.sync_submodule_gitlinks import SyncError
from scripts.sync_submodule_gitlinks import _align_mirrors
from scripts.sync_submodule_gitlinks import _checkout_target
from scripts.sync_submodule_gitlinks import _default_root
from scripts.sync_submodule_gitlinks import _git
from scripts.sync_submodule_gitlinks import main
from scripts.sync_submodule_gitlinks import mirror_remotes
from scripts.sync_submodule_gitlinks import submodule_paths
from scripts.sync_submodule_gitlinks import sync_submodule
from scripts.sync_submodule_gitlinks import trees_match

_GITMODULES: Final = """
[submodule "frontend"]
\tpath = frontend
\turl = git@github.com:acme/frontend.git
[submodule "ios"]
\tpath = ios
\turl = git@github.com:acme/ios.git
"""


class TestSubmodulePaths:
    """Cover reading declared submodule paths."""

    def test_reads_paths_in_declaration_order(self) -> None:
        """Paths come back in the order the file declares them."""
        assert submodule_paths(_GITMODULES) == ["frontend", "ios"]

    def test_empty_file_yields_nothing(self) -> None:
        """A file without submodules produces no paths."""
        assert submodule_paths("") == []

    def test_blank_path_values_are_skipped(self) -> None:
        """A malformed empty path entry is ignored rather than yielding ''."""
        assert submodule_paths('[submodule "x"]\n\tpath =\n') == []


class TestTreesMatch:
    """Cover the guard that permits a mirror force-align."""

    def test_empty_diff_means_identical(self) -> None:
        """No diff output means the two commits carry the same tree."""
        with patch("scripts.sync_submodule_gitlinks._git", return_value=(0, "")):
            assert trees_match(Path("."), "a", "b") is True

    def test_any_diff_blocks_alignment(self) -> None:
        """Differing content is never treated as safe to overwrite."""
        with patch("scripts.sync_submodule_gitlinks._git", return_value=(0, " f | 2 +-")):
            assert trees_match(Path("."), "a", "b") is False

    def test_failed_diff_blocks_alignment(self) -> None:
        """A diff that cannot run is treated as unsafe, not as identical."""
        with patch("scripts.sync_submodule_gitlinks._git", return_value=(1, "")):
            assert trees_match(Path("."), "a", "b") is False


class TestMirrorRemotes:
    """Cover mirror discovery."""

    def test_canonical_remote_is_excluded(self) -> None:
        """``origin`` is the target, never something to align."""
        with patch("scripts.sync_submodule_gitlinks._git", return_value=(0, "origin\nholzera")):
            assert mirror_remotes(Path(".")) == ["holzera"]

    def test_no_mirrors_yields_empty(self) -> None:
        """A submodule with only the canonical remote has nothing to align."""
        with patch("scripts.sync_submodule_gitlinks._git", return_value=(0, "origin")):
            assert mirror_remotes(Path(".")) == []


class TestMain:
    """Cover the entry point."""

    def test_missing_gitmodules_is_an_error(self, tmp_path: Path) -> None:
        """Without a .gitmodules there is nothing to sync and it is reported."""
        with patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path):
            assert main([]) == 1

    def test_reports_when_everything_is_canonical(self, tmp_path: Path) -> None:
        """A fully-synced tree completes without restaging anything."""
        (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks._is_linked_worktree", return_value=False),
            patch("scripts.sync_submodule_gitlinks.sync_submodule", return_value=False),
        ):
            assert main([]) == 0

    def test_reports_restaged_gitlinks(self, tmp_path: Path) -> None:
        """Changed gitlinks are counted so the caller knows to commit."""
        (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks._is_linked_worktree", return_value=False),
            patch("scripts.sync_submodule_gitlinks.sync_submodule", return_value=True),
        ):
            assert main([]) == 0

    def test_unknown_exclude_exits_nonzero(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Reject typos in explicit --exclude paths instead of silently ignoring them.

        Given: A repository declaring frontend and ios in .gitmodules.
        When: main runs with --exclude pointing to an undeclared path.
        Then: It prints an error and exits with status one before syncing anything.
        """
        (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks.sync_submodule") as run,
        ):
            assert main(["--exclude", "missing"]) == 1
        run.assert_not_called()
        assert "unknown excluded submodule(s): missing" in capsys.readouterr().out

    def test_explicit_exclude_skips_module_visibly(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Skip explicitly excluded declared modules with visible reporting.

        Given: A repository declaring frontend and ios in .gitmodules.
        When: main runs with --exclude ios and --align-mirrors.
        Then: Only frontend is synced and aligned, while ios is visibly skipped.
        """
        (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks._is_linked_worktree", return_value=False),
            patch("scripts.sync_submodule_gitlinks.sync_submodule", return_value=False) as run,
            patch("scripts.sync_submodule_gitlinks._parent_pins", return_value=(_OLD, _TARGET)),
            patch("scripts.sync_submodule_gitlinks._verify_checkout"),
            patch("scripts.sync_submodule_gitlinks._align_mirrors") as align,
        ):
            assert main(["--exclude", "ios", "--align-mirrors"]) == 0
        run.assert_called_once_with(tmp_path, "frontend")
        align.assert_called_once_with(tmp_path / "frontend", "frontend", _TARGET)
        out = capsys.readouterr().out
        assert "ios: skipped (excluded)" in out
        assert "1 module(s) skipped" in out

    def test_linked_worktree_skips_cleanly_absent_optional_polygon(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Skip cleanly uninitialised data/polygon in linked worktrees with a visible notice.

        Given: A linked worktree declaring frontend and data/polygon where data/polygon is absent.
        When: main runs without explicit exclusions.
        Then: frontend syncs, data/polygon is visibly skipped, and exit status is zero.
        """
        gitmodules = _GITMODULES + '[submodule "data/polygon"]\n\tpath = data/polygon\n'
        (tmp_path / ".gitmodules").write_text(gitmodules, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks._is_linked_worktree", return_value=True),
            patch("scripts.sync_submodule_gitlinks.sync_submodule", return_value=False) as run,
        ):
            assert main([]) == 0
        assert [call.args[1] for call in run.call_args_list] == ["frontend", "ios"]
        out = capsys.readouterr().out
        assert "data/polygon: skipped (optional in linked worktree, not initialised)" in out
        assert "1 module(s) skipped" in out

    def test_worktree_probe_error_exits_nonzero(
        self, tmp_path: Path, capsys: pytest.CaptureFixture[str]
    ) -> None:
        """Fail closed when parent worktree inspection fails.

        Given: A directory with .gitmodules that is not a readable Git repository.
        When: main probes whether the parent is a linked worktree.
        Then: It reports the error and returns status one.
        """
        (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
        with (
            patch("scripts.sync_submodule_gitlinks._default_root", return_value=tmp_path),
            patch("scripts.sync_submodule_gitlinks._git", return_value=(0, "only-one-line")),
        ):
            assert main([]) == 1
        assert "cannot inspect parent worktree layout" in capsys.readouterr().out


class TestAlignMirrors:
    """Cover the force-align decision — the destructive path, so pinned hardest."""

    def test_identical_tree_is_force_aligned(self) -> None:
        """A divergent squash with the same tree is leased to the fetched head."""
        git = MagicMock(side_effect=[(0, ""), (0, "stale"), (0, ""), (0, "")])
        with (
            patch("scripts.sync_submodule_gitlinks.mirror_remotes", return_value=["holzera"]),
            patch.object(sync, "_is_ancestor", return_value=False),
            patch("scripts.sync_submodule_gitlinks.trees_match", return_value=True),
            patch("scripts.sync_submodule_gitlinks._git", git),
        ):
            _align_mirrors(Path("."), "frontend", "canonical")
        pushed = [c for c in git.call_args_list if "push" in c.args]
        assert len(pushed) == 1
        assert "--force-with-lease=refs/heads/master:stale" in pushed[0].args

    def test_divergent_content_is_never_force_pushed(self) -> None:
        """A mirror holding content absent from origin is REFUSED, not overwritten.

        This is the whole safety property: force-aligning here would destroy work
        that never went through review.
        """
        git = MagicMock(side_effect=[(0, ""), (0, "stale")])
        with (
            patch("scripts.sync_submodule_gitlinks.mirror_remotes", return_value=["holzera"]),
            patch.object(sync, "_is_ancestor", return_value=False),
            patch("scripts.sync_submodule_gitlinks.trees_match", return_value=False),
            patch("scripts.sync_submodule_gitlinks._git", git),
            pytest.raises(SyncError, match="unresolved mirrors"),
        ):
            _align_mirrors(Path("."), "frontend", "canonical")
        assert not [c for c in git.call_args_list if "push" in c.args]

    def test_already_aligned_mirror_is_left_alone(self) -> None:
        """A mirror already at the canonical commit needs no push."""
        git = MagicMock(side_effect=[(0, ""), (0, "canonical")])
        with (
            patch("scripts.sync_submodule_gitlinks.mirror_remotes", return_value=["holzera"]),
            patch("scripts.sync_submodule_gitlinks._git", git),
        ):
            _align_mirrors(Path("."), "frontend", "canonical")
        assert not [c for c in git.call_args_list if "push" in c.args]

    def test_unreachable_mirror_is_skipped(self) -> None:
        """A mirror that cannot be fetched is reported and left untouched."""
        git = MagicMock(side_effect=[(1, "")])
        with (
            patch("scripts.sync_submodule_gitlinks.mirror_remotes", return_value=["holzera"]),
            patch("scripts.sync_submodule_gitlinks._git", git),
            pytest.raises(SyncError, match="unresolved mirrors"),
        ):
            _align_mirrors(Path("."), "frontend", "canonical")
        assert not [c for c in git.call_args_list if "push" in c.args]

    def test_failed_push_is_reported_as_unresolved(self) -> None:
        """A rejected force-push is surfaced without aborting the sweep."""
        git = MagicMock(side_effect=[(0, ""), (0, "stale"), (1, "")])
        with (
            patch("scripts.sync_submodule_gitlinks.mirror_remotes", return_value=["holzera"]),
            patch.object(sync, "_is_ancestor", return_value=False),
            patch("scripts.sync_submodule_gitlinks.trees_match", return_value=True),
            patch("scripts.sync_submodule_gitlinks._git", git),
            pytest.raises(SyncError, match="unresolved mirrors"),
        ):
            _align_mirrors(Path("."), "frontend", "canonical")


class TestPrimitives:
    """Cover the thin git wrapper and root discovery."""

    def test_default_root_is_the_repository_root(self) -> None:
        """The script locates the repo as its own parent directory."""
        assert (_default_root() / "scripts" / "sync_submodule_gitlinks.py").is_file()

    def test_git_returns_status_and_trimmed_stdout(self) -> None:
        """The wrapper surfaces the exit status and strips trailing whitespace."""
        with patch.object(
            sync.subprocess, "run", return_value=MagicMock(returncode=0, stdout="true\n")
        ):
            assert _git(_default_root(), "rev-parse", "--is-inside-work-tree") == (0, "true")


_ORIGIN: Final = "refs/remotes/origin/master"
_MASTER: Final = "refs/heads/master"
_TARGET: Final = "a" * 40
_OLD: Final = "b" * 40
_OK: Final = (0, "")
_DETACHED: Final = (1, "")
_CURRENT: Final = (0, _TARGET)
_ATTACHED: Final = (0, _MASTER)
_TRACKING: Final = (0, _ORIGIN)
_NO_OP: Final = (
    0,
    "\n".join(f"__nonexistent_marker__/{name}" for name, _ in sync._ACTIVE_OPERATION_MARKERS),
)
_VERIFIED: Final = [_NO_OP, _OK, _ATTACHED, _CURRENT, _TRACKING, _CURRENT]


def _pins(committed: str, staged: str) -> list[tuple[int, str]]:
    """Return a parent tree entry and its corresponding stage-zero index entry."""
    return [
        (0, f"160000 commit {committed}\tfrontend\0"),
        (0, f"160000 {staged} 0\tfrontend\0"),
    ]


@pytest.fixture
def checkout(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Isolate parent staging from the separately tested checkout and mirror operations."""
    (tmp_path / "frontend" / ".git").mkdir(parents=True)
    monkeypatch.setattr(sync, "_require_initialised_checkout", MagicMock())
    monkeypatch.setattr(sync, "_require_no_active_operation", MagicMock())
    monkeypatch.setattr(sync, "_checkout_target", MagicMock())
    monkeypatch.setattr(sync, "_align_mirrors", MagicMock())
    monkeypatch.setattr(sync, "_verify_checkout", MagicMock())
    return tmp_path


class TestSyncSubmodule:
    """Verify parent history, staged conflicts, and reported results."""

    def test_uninitialised_submodule_is_unresolved(self, tmp_path: Path) -> None:
        """A missing checkout requires action and cannot count as canonical."""
        with pytest.raises(SyncError, match="initialised"):
            sync_submodule(tmp_path, "frontend")

    @pytest.mark.parametrize("committed", [_TARGET, _OLD])
    def test_current_pin_still_repairs_checkout(self, checkout: Path, committed: str) -> None:
        """A matching index pin still requires a clean master tracking origin."""
        pins = _pins(committed, _TARGET)
        ancestry = [] if committed == _TARGET else [_OK]
        git = MagicMock(side_effect=pins + [_OK, _CURRENT] + ancestry + pins)
        with patch.object(sync, "_git", git), patch.object(sync, "_checkout_target") as move:
            assert sync_submodule(checkout, "frontend") is False
        move.assert_called_once_with(checkout / "frontend", _TARGET)
        assert not any("add" in call.args for call in git.call_args_list)

    def test_stages_only_the_stale_index_entry(self, checkout: Path) -> None:
        """Pin the exact checkout even when the submodule needed no branch movement."""
        before = _pins(_OLD, _OLD)
        git = MagicMock(
            side_effect=before + [_OK, _CURRENT, _OK] + before + [_OK] + _pins(_OLD, _TARGET)
        )
        with patch.object(sync, "_git", git):
            assert sync_submodule(checkout, "frontend") is True
        git.assert_any_call(
            checkout / "frontend",
            "fetch",
            "--quiet",
            "--no-tags",
            "--no-recurse-submodules",
            "origin",
            f"{_MASTER}:{_ORIGIN}",
        )
        git.assert_any_call(checkout, "add", "--", "frontend")

    @pytest.mark.parametrize(
        ("responses", "error"),
        [
            ([(1, "")], "ls-tree"),
            ([(0, ""), _OK], "parent HEAD"),
            ([(0, "100644 blob x\tfrontend\0"), _OK], "parent HEAD"),
            (
                _pins(_OLD, _OLD)[:1] + [(0, "160000 one 1\tfrontend\000160000 two 2\tfrontend\0")],
                "parent index",
            ),
            (_pins(_OLD, _OLD)[:1] + [(0, "100644 x 0\tfrontend\0")], "parent index"),
            (_pins(_OLD, _OLD)[:1] + [(0, "160000 x 2\tfrontend\0")], "parent index"),
            (_pins(_OLD, _OLD) + [(1, "")], "fetch"),
            (_pins(_OLD, _OLD) + [_OK, (1, "")], "rev-parse"),
            (_pins(_OLD, _OLD) + [_OK, _OK], "cannot resolve"),
            (_pins(_OLD, "unrelated") + [_OK, _CURRENT], "staged gitlink"),
            (_pins(_OLD, _OLD) + [_OK, _CURRENT, (128, "")], "ancestry"),
            (_pins(_OLD, _OLD) + [_OK, _CURRENT, (1, ""), _OK], "newer"),
            (_pins(_OLD, _OLD) + [_OK, _CURRENT, (1, ""), (1, ""), (0, "diff")], "diverges"),
            (_pins(_OLD, _OLD) + [_OK, _CURRENT, _OK] + _pins(_OLD, "moved"), "moved"),
        ],
    )
    def test_safety_failures_preserve_index(
        self, checkout: Path, responses: list[tuple[int, str]], error: str
    ) -> None:
        """A missing proof or a competing index edit must prevent staging."""
        with (
            patch.object(sync, "_git", side_effect=responses) as git,
            pytest.raises(SyncError, match=error),
        ):
            sync_submodule(checkout, "frontend")
        assert not any("add" in call.args for call in git.call_args_list)

    def test_identical_squash_tree_can_replace_diverged_commit(self, checkout: Path) -> None:
        """Two divergent commits may carry an identical reviewed tree."""
        before = _pins(_OLD, _OLD)
        responses = (
            before + [_OK, _CURRENT, (1, ""), (1, ""), _OK] + before + [_OK] + _pins(_OLD, _TARGET)
        )
        with patch.object(sync, "_git", side_effect=responses):
            assert sync_submodule(checkout, "frontend") is True

    @pytest.mark.parametrize("result", [[(1, "")], [_OK, *_pins(_OLD, _OLD)]])
    def test_unverified_add_is_an_error(
        self, checkout: Path, result: list[tuple[int, str]]
    ) -> None:
        """Refuse to report success for a failed or ineffective add."""
        before = _pins(_OLD, _OLD)
        responses = before + [_OK, _CURRENT, _OK] + before + result
        with patch.object(sync, "_git", side_effect=responses), pytest.raises(SyncError):
            sync_submodule(checkout, "frontend")

    def test_checkout_failure_stops_before_add(self, checkout: Path) -> None:
        """A checkout error propagates without moving any index entry."""
        responses = _pins(_OLD, _OLD) + [_OK, _CURRENT, _OK]
        with (
            patch.object(sync, "_git", side_effect=responses),
            patch.object(sync, "_checkout_target", side_effect=SyncError("switch")),
            pytest.raises(SyncError, match="switch"),
        ):
            sync_submodule(checkout, "frontend")


class TestCheckoutTarget:
    """Cover tracking repair, safe fast-forward and refusal paths."""

    def test_fast_forward_preserves_master(self) -> None:
        """A clean master behind origin may only move by fast-forward."""
        responses = [_NO_OP, _OK, _ATTACHED, (0, _OLD), _OK, (0, _OLD), _OK, _TRACKING, *_VERIFIED]
        with patch.object(sync, "_git", side_effect=responses) as git:
            _checkout_target(Path("."), _TARGET)
        git.assert_any_call(
            Path("."),
            "merge",
            "--quiet",
            "--ff-only",
            "--no-autostash",
            "--no-overwrite-ignore",
            _TARGET,
        )
        assert not any("switch" in call.args for call in git.call_args_list)

    @pytest.mark.parametrize("master", [[(1, "")], [_CURRENT, _OK]])
    def test_detached_at_target_repairs_tracking(self, master: list[tuple[int, str]]) -> None:
        """Attach or create master even when the detached HEAD is current."""
        responses = [
            _NO_OP,
            _OK,
            _DETACHED,
            _CURRENT,
            _OK,
            *master,
            _OK,
            _CURRENT,
            _OK,
            _OK,
            *_VERIFIED,
        ]
        with patch.object(sync, "_git", side_effect=responses) as git:
            _checkout_target(Path("."), _TARGET)
        assert any("switch" in call.args for call in git.call_args_list)
        assert not any("--detach" in call.args for call in git.call_args_list)
        git.assert_any_call(Path("."), "branch", f"--set-upstream-to={_ORIGIN}", "master")

    @pytest.mark.parametrize(
        ("responses", "error"),
        [
            ([_NO_OP, (0, "?? local")], "local changes"),
            ([_NO_OP, _OK, (128, "")], "active branch"),
            ([_NO_OP, _OK, (0, "refs/heads/topic")], "active branch"),
            ([_NO_OP, _OK, _DETACHED, _CURRENT, (1, "")], "absent"),
            ([_NO_OP, _OK, _DETACHED, _CURRENT, _OK, (128, "")], "local master"),
            ([_NO_OP, _OK, _DETACHED, _CURRENT, _OK, _CURRENT, (1, "")], "local master"),
            ([_NO_OP, _OK, _DETACHED, _CURRENT, _OK, _CURRENT, _OK, (128, "")], "switch"),
            ([_NO_OP, _OK, _ATTACHED, _CURRENT, _OK, (0, _OLD), (1, "")], "merge"),
            ([_NO_OP, _OK, _ATTACHED, _CURRENT, _OK, _CURRENT, _OK, (1, "")], "branch"),
        ],
    )
    def test_checkout_stops_on_unsafe_or_failed_steps(
        self, responses: list[tuple[int, str]], error: str
    ) -> None:
        """A failed step never falls back to a detached checkout."""
        with (
            patch.object(sync, "_git", side_effect=responses),
            pytest.raises(SyncError, match=error),
        ):
            _checkout_target(Path("."), _TARGET)

    @pytest.mark.parametrize(
        "responses",
        [
            [_NO_OP, _OK, _DETACHED],
            [_NO_OP, _OK, _ATTACHED, (0, _OLD)],
            [_NO_OP, _OK, _ATTACHED, _CURRENT, _OK],
            [_NO_OP, _OK, _ATTACHED, _CURRENT, _TRACKING, (0, _OLD)],
        ],
    )
    def test_detects_checkout_moves(self, responses: list[tuple[int, str]]) -> None:
        """Verify the actual branch, HEAD, upstream name and fetched commit again."""
        with patch.object(sync, "_git", side_effect=responses), pytest.raises(SyncError):
            sync._verify_checkout(Path("."), _TARGET)


class TestOperationAndInitialisationGuards:
    """Cover active-operation marker probing and partial-initialisation diagnostics."""

    def test_malformed_git_path_output_fails_closed(self, tmp_path: Path) -> None:
        """Fail closed when rev-parse returns fewer marker paths than requested.

        Given: A mocked rev-parse response returning an incomplete line count.
        When: _require_no_active_operation checks the repository.
        Then: It raises SyncError rather than assuming no operation is active.
        """
        with (
            patch.object(sync, "_git", return_value=(0, ".git/BISECT_START")),
            pytest.raises(SyncError, match="active git operation state"),
        ):
            sync._require_no_active_operation(tmp_path)

    def test_absolute_operation_marker_path_is_detected(self, tmp_path: Path) -> None:
        """Detect active operation markers reported as absolute paths by linked worktrees.

        Given: An existing absolute BISECT_LOG path returned by rev-parse --git-path.
        When: _require_no_active_operation checks the repository.
        Then: It refuses with an active bisect message.
        """
        marker = tmp_path / "linked-wt-bisect"
        marker.write_text("bisect\n", encoding="utf-8")
        lines = [
            str(marker) if name == "BISECT_LOG" else f"__missing__/{name}"
            for name, _ in sync._ACTIVE_OPERATION_MARKERS
        ]
        with (
            patch.object(sync, "_git", return_value=(0, "\n".join(lines))),
            pytest.raises(SyncError, match="active git bisect operation"),
        ):
            sync._require_no_active_operation(tmp_path)

    def test_initialisation_checks_detect_empty_file_and_broken_git(self, tmp_path: Path) -> None:
        """Distinguish cleanly uninitialised directories from partially initialised checkouts.

        Given: Absent, empty, regular-file, stray-file, and broken-.git submodule targets.
        When: _is_cleanly_uninitialised and _require_initialised_checkout inspect them.
        Then: Only absent and empty directories count as cleanly uninitialised, and broken
            or non-empty targets report partially initialised.
        """
        absent = tmp_path / "absent"
        assert sync._is_cleanly_uninitialised(absent) is True

        empty_dir = tmp_path / "empty"
        empty_dir.mkdir()
        assert sync._is_cleanly_uninitialised(empty_dir) is True

        regular_file = tmp_path / "file"
        regular_file.write_text("stray", encoding="utf-8")
        assert sync._is_cleanly_uninitialised(regular_file) is False
        with pytest.raises(SyncError, match="partially initialised"):
            sync._require_initialised_checkout(regular_file)

        stray_dir = tmp_path / "stray"
        stray_dir.mkdir()
        (stray_dir / "orphan.txt").write_text("leftover", encoding="utf-8")
        assert sync._is_cleanly_uninitialised(stray_dir) is False
        with pytest.raises(SyncError, match="partially initialised"):
            sync._require_initialised_checkout(stray_dir)

        broken_git = tmp_path / "broken"
        (broken_git / ".git").mkdir(parents=True)
        assert sync._is_cleanly_uninitialised(broken_git) is False
        with (
            patch.object(sync, "_git", return_value=(0, str(tmp_path))),
            pytest.raises(SyncError, match="partially initialised"),
        ):
            sync._require_initialised_checkout(broken_git)


def test_missing_mirror_branch_is_unresolved() -> None:
    """Reject the stdout of a failed mirror ref lookup.

    Given: The mirror fetch succeeds but its master ref cannot be resolved.
    When: The owner requests mirror alignment.
    Then: The unresolved mirror is reported without pushing.
    """
    with (
        patch.object(sync, "mirror_remotes", return_value=["mirror"]),
        patch.object(sync, "_git", side_effect=[_OK, (1, "mirror/master")]),
        pytest.raises(SyncError, match="mirror"),
    ):
        _align_mirrors(Path("."), "frontend", _TARGET)


def test_reports_partial_failure_and_continues(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    """Report partial failure after processing the remaining submodules.

    Given: The first of two declared modules has local changes.
    When: The command synchronizes both modules.
    Then: The second module is processed and the command returns a failure.
    """
    (tmp_path / ".gitmodules").write_text(_GITMODULES, encoding="utf-8")
    with (
        patch.object(sync, "_default_root", return_value=tmp_path),
        patch.object(sync, "_is_linked_worktree", return_value=False),
        patch.object(sync, "sync_submodule", side_effect=[SyncError("dirty"), True]) as run,
    ):
        assert main([]) == 1
    assert run.call_count == 2
    output = capsys.readouterr().out
    assert "frontend: unresolved" in output
    assert "1 gitlink(s) restaged" in output
    assert "all gitlinks" not in output
