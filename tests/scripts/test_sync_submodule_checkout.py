"""Exercise submodule branch, tracking and gitlink repairs against local Git repositories."""

import os
import shutil
import subprocess
from pathlib import Path

import pytest

from scripts import sync_submodule_gitlinks as sync
from scripts.sync_submodule_gitlinks import SyncError
from scripts.sync_submodule_gitlinks import sync_submodule


def _git(root: Path, *args: str, data: str | None = None) -> str:
    """Run Git in a temporary repository and require success."""
    result = subprocess.run(
        ["git", *args], cwd=root, input=data, check=True, text=True, capture_output=True
    )
    return result.stdout.strip()


def _git_expect_failure(root: Path, *args: str) -> None:
    """Run one Git command expected to stop with a conflict or nonzero exit."""
    result = subprocess.run(["git", *args], cwd=root, check=False, text=True, capture_output=True)
    assert result.returncode != 0


def _git_path(root: Path, marker: str) -> Path:
    """Resolve one Git state marker path in ``root``, handling linked worktrees."""
    raw = Path(_git(root, "rev-parse", "--git-path", marker))
    return raw if raw.is_absolute() else root / raw


def _upstream_or_empty(root: Path) -> str:
    """Read the configured upstream for ``master``, or an empty string if unset."""
    return _git(root, "for-each-ref", "--format=%(upstream)", "refs/heads/master")


def _isolate_git(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Limit Git to file transport and an isolated configuration without hooks or signing."""
    for key in list(os.environ):
        if key.startswith("GIT_"):
            monkeypatch.delenv(key)
    empty = tmp_path / "empty"
    empty.mkdir()
    monkeypatch.setenv("HOME", str(tmp_path))
    monkeypatch.setenv("XDG_CONFIG_HOME", str(tmp_path))
    monkeypatch.setenv("GIT_CONFIG_GLOBAL", os.devnull)
    monkeypatch.setenv("GIT_CONFIG_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_ATTR_NOSYSTEM", "1")
    monkeypatch.setenv("GIT_TEMPLATE_DIR", str(empty))
    monkeypatch.setenv("GIT_ALLOW_PROTOCOL", "file")
    monkeypatch.setenv("GIT_TERMINAL_PROMPT", "0")
    settings = {
        "user.name": "Gitlink Test",
        "user.email": "gitlink@example.invalid",
        "core.hooksPath": str(empty),
        "commit.gpgSign": "false",
        "push.gpgSign": "false",
    }
    monkeypatch.setenv("GIT_CONFIG_COUNT", str(len(settings)))
    for index, (key, value) in enumerate(settings.items()):
        monkeypatch.setenv(f"GIT_CONFIG_KEY_{index}", key)
        monkeypatch.setenv(f"GIT_CONFIG_VALUE_{index}", value)


def _commit(root: Path, content: str) -> None:
    """Record a distinct revision of the tracked file."""
    (root / "tracked").write_text(content, encoding="utf-8")
    _git(root, "add", "tracked")
    _git(root, "commit", "-m", content)


def _copy_template(template: Path, target: Path) -> Path:
    """Copy finished repositories and point their remotes at the copied origins.

    Building them takes about 20 Git processes, a copy takes none. The committed
    ``.gitmodules`` holds relative URLs, so only the local configurations name
    the template. One that still did would let a test change the shared origin.

    Args:
        template: Directory with the finished repositories.
        target: Directory of one test.

    Returns:
        The copied parent repository.
    """
    shutil.copytree(
        template, target, dirs_exist_ok=True, ignore=shutil.ignore_patterns("empty", "*.sample")
    )
    rewritten = 0
    for config in (target / "parent" / ".git").rglob("config"):
        text = config.read_text(encoding="utf-8")
        moved = text.replace(template.as_posix(), target.as_posix())
        rewritten += moved != text
        config.write_text(moved, encoding="utf-8")
    assert rewritten > 1
    return target / "parent"


@pytest.fixture(scope="module")
def parent_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build the parent with one submodule once per test process."""
    template = tmp_path_factory.mktemp("parent-template")
    with pytest.MonkeyPatch.context() as monkeypatch:
        _isolate_git(template, monkeypatch)
        _build_parent(template)
    return template


@pytest.fixture
def parent(parent_template: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Give each test its own copy of the parent, its submodule and the origin."""
    _isolate_git(tmp_path, monkeypatch)
    return _copy_template(parent_template, tmp_path)


def _build_parent(tmp_path: Path) -> None:
    """Pin a genuine submodule, then advance only its local bare origin."""
    source = tmp_path / "source"
    root = tmp_path / "parent"
    origin = (tmp_path / "origin.git").as_uri()
    _git(tmp_path, "init", "--bare", "--initial-branch=master", "origin.git")
    _git(tmp_path, "init", "--initial-branch=master", "source")
    _commit(source, "initial")
    _git(source, "push", origin, "master")
    _git(tmp_path, "init", "--initial-branch=master", "parent")
    _git(root, "submodule", "add", "../origin.git", "module")
    _git(root, "commit", "-m", "Record the initial gitlink")
    (source / "incoming").write_text("upstream", encoding="utf-8")
    _git(source, "add", "incoming")
    _commit(source, "reviewed")
    _git(source, "push", origin, "master")


def _assert_canonical(parent: Path) -> None:
    """Compare the branch, upstream and staged gitlink with the actual bare origin."""
    module = parent / "module"
    target = _git(parent.parent / "origin.git", "rev-parse", "refs/heads/master")
    assert _git(module, "symbolic-ref", "HEAD") == "refs/heads/master"
    assert _git(module, "rev-parse", "--symbolic-full-name", "@{u}") == "refs/remotes/origin/master"
    assert _git(module, "rev-parse", "HEAD") == target
    assert _git(module, "rev-parse", "@{u}") == target
    assert _git(module, "status", "--porcelain") == ""
    assert _git(parent, "ls-files", "--stage", "module") == f"160000 {target} 0\tmodule"


def _assert_refused(parent: Path, *, module_path: str = "module") -> None:
    """Require a refusal that preserves the checkout, upstream, indexes and local work."""
    module = parent / module_path
    branch = _git(module, "branch", "--show-current")
    head = _git(module, "rev-parse", "HEAD")
    master = _git(module, "rev-parse", "refs/heads/master")
    upstream = _upstream_or_empty(module)
    status = _git(module, "status", "--porcelain")
    index = _git(module, "ls-files", "--stage")
    parent_index = _git(parent, "ls-files", "--stage")
    with pytest.raises(SyncError):
        sync_submodule(parent, module_path)
    assert _git(module, "branch", "--show-current") == branch
    assert _git(module, "rev-parse", "HEAD") == head
    assert _git(module, "rev-parse", "refs/heads/master") == master
    assert _upstream_or_empty(module) == upstream
    assert _git(module, "status", "--porcelain") == status
    assert _git(module, "ls-files", "--stage") == index
    assert _git(parent, "ls-files", "--stage") == parent_index


@pytest.mark.parametrize("revision", ["HEAD", "origin/master"])
def test_detached_submodule_repairs_branch_and_stages_pin(parent: Path, revision: str) -> None:
    """Restore master even when the detached checkout already matches the target.

    Given: the parent pins the first commit and HEAD is detached at either revision.
    When: the submodule is synced twice.
    Then: only the first sync stages a gitlink and master tracks the reviewed revision.
    """
    module = parent / "module"
    initial = _git(parent, "rev-parse", "HEAD:module")
    _git(module, "fetch", "origin")
    _git(module, "switch", "--detach", revision)
    assert sync_submodule(parent, "module") is True
    _assert_canonical(parent)
    assert _git(parent, "rev-parse", "HEAD:module") == initial
    assert _git(parent, "diff", "--cached", "--name-only") == "module"
    assert sync_submodule(parent, "module") is False
    _assert_canonical(parent)


@pytest.mark.parametrize(
    "change",
    [
        ("branch", "--unset-upstream", "master"),
        ("branch", "--set-upstream-to=backup", "master"),
        ("switch", "--detach"),
    ],
)
def test_tracking_repair_without_restaging(parent: Path, change: tuple[str, ...]) -> None:
    """Repair the tracking checkout even if the gitlink is current.

    Given: the reviewed commit is checked out detached or with incorrect tracking.
    When: the submodule is synced.
    Then: the upstream is origin/master and the parent stays clean.
    """
    module = parent / "module"
    _git(module, "fetch", "origin")
    _git(module, "merge", "--ff-only", "origin/master")
    _git(parent, "commit", "-am", "Pin the reviewed revision")
    _git(module, "branch", "backup")
    _git(module, *change)
    assert sync_submodule(parent, "module") is False
    _assert_canonical(parent)
    assert _git(parent, "status", "--porcelain") == ""


def test_missing_master_is_created_from_origin(parent: Path) -> None:
    """Create the local tracking branch when a detached checkout lacks it.

    Given: the submodule has only a detached older commit and remote tracking refs.
    When: the submodule is synced.
    Then: the parent stages the reviewed commit and master tracks origin/master.
    """
    module = parent / "module"
    _git(module, "switch", "--detach")
    _git(module, "branch", "--delete", "master")
    assert sync_submodule(parent, "module") is True
    _assert_canonical(parent)


@pytest.mark.parametrize(
    "setup",
    [
        pytest.param(("merge", "--ff-only", "origin/master"), id="ahead"),
        pytest.param(("switch", "master"), id="diverged"),
        pytest.param(("switch", "--detach", "origin/master"), id="unique-detached"),
        pytest.param(("switch", "-c", "feature"), id="feature"),
    ],
)
def test_local_history_is_preserved(parent: Path, setup: tuple[str, ...]) -> None:
    """Keep local history reachable in its original checkout.

    Given: an unpublished commit on master, a topic branch or a detached HEAD.
    When: the submodule is synced.
    Then: Git keeps the local commit checked out and the parent index untouched.
    """
    module = parent / "module"
    _git(module, "fetch", "origin")
    _git(module, *setup)
    _commit(module, "unpublished")
    _assert_refused(parent)


@pytest.mark.parametrize("state", ["unstaged", "staged", "untracked", "ignored-collision"])
def test_local_file_changes_are_preserved(parent: Path, state: str) -> None:
    """Preserve local files including ignored files obstructing a fast-forward.

    Given: local edits or an untracked file in the submodule.
    When: the submodule is synced.
    Then: the file contents and both indexes remain intact.
    """
    module = parent / "module"
    local = module / "tracked"
    if state == "untracked":
        local = module / "incoming"
    if state == "ignored-collision":
        local = module / "incoming"
        excludes = parent.parent / "excludes"
        excludes.write_text("incoming\n", encoding="utf-8")
        _git(module, "config", "core.excludesFile", str(excludes))
    local.write_text("local edits", encoding="utf-8")
    if state == "staged":
        _git(module, "add", "tracked")
    _assert_refused(parent)
    assert local.read_text(encoding="utf-8") == "local edits"


def test_already_staged_local_gitlink_is_preserved(parent: Path) -> None:
    """Respect an unrelated gitlink change already in the parent's index.

    Given: a staged topic commit distinct from both the old pin and origin/master.
    When: the submodule is synced from clean master.
    Then: the staged topic pin and the local checkout stay intact.
    """
    module = parent / "module"
    _git(module, "switch", "-c", "topic")
    _commit(module, "pending review")
    _git(parent, "add", "module")
    _git(module, "switch", "master")
    _assert_refused(parent)


def test_busy_master_in_other_worktree_is_preserved(parent: Path) -> None:
    """Keep a master branch checked out in another worktree intact.

    Given: this checkout is detached and a second worktree holds master.
    When: the submodule is synced.
    Then: both worktrees keep their revisions and the parent index stays unchanged.
    """
    module = parent / "module"
    other = parent.parent / "other"
    _git(module, "switch", "--detach")
    _git(module, "worktree", "add", str(other), "master")
    initial = _git(other, "rev-parse", "HEAD")
    _assert_refused(parent)
    assert _git(other, "rev-parse", "HEAD") == initial
    assert _git(other, "branch", "--show-current") == "master"
    assert _git(other, "status", "--porcelain") == ""


def test_local_master_behind_detached_checkout_is_preserved(parent: Path) -> None:
    """Check master for local history independently of the detached checkout.

    Given: master has unpublished work while HEAD is detached at origin/master.
    When: the submodule is synced.
    Then: master keeps the unpublished commit and the stale pin stays untouched.
    """
    module = parent / "module"
    _commit(module, "local master work")
    _git(module, "fetch", "origin")
    _git(module, "switch", "--detach", "origin/master")
    _assert_refused(parent)


def test_active_topic_at_shared_commit_is_preserved(parent: Path) -> None:
    """Leave an active topic branch alone even before its first commit.

    Given: the active branch points at a shared ancestor of origin/master.
    When: the submodule is synced.
    Then: the checkout remains on the topic and the parent pin stays untouched.
    """
    _git(parent / "module", "switch", "-c", "topic")
    _assert_refused(parent)


def test_unrelated_parent_changes_stay_staged(parent: Path) -> None:
    """Limit parent index changes to the requested gitlink.

    Given: a staged file with further unstaged edits in the parent.
    When: a clean submodule fast-forwards.
    Then: the staged and working versions of the unrelated file stay distinct.
    """
    note = parent / "note"
    note.write_text("staged", encoding="utf-8")
    _git(parent, "add", "note")
    note.write_text("working copy", encoding="utf-8")
    assert sync_submodule(parent, "module") is True
    _assert_canonical(parent)
    assert _git(parent, "show", ":note") == "staged"
    assert note.read_text(encoding="utf-8") == "working copy"


def test_newer_committed_pin_is_preserved(parent: Path) -> None:
    """Refuse to rewind a parent pin that is already ahead of origin/master.

    Given: the parent records a descendant of the fetched commit.
    When: the submodule is synced from an older local master.
    Then: the newer committed pin is left intact.
    """
    module = parent / "module"
    _git(module, "fetch", "origin")
    _git(module, "switch", "-c", "newer", "origin/master")
    _commit(module, "newer than reviewed")
    _git(parent, "commit", "-am", "Pin newer revision")
    _git(module, "switch", "master")
    _assert_refused(parent)


@pytest.mark.parametrize("conflict", [False, True], ids=["removed", "unmerged"])
def test_missing_stage_zero_gitlink_is_preserved(parent: Path, conflict: bool) -> None:
    """Preserve a staged gitlink deletion or an unresolved index conflict.

    Given: the parent lacks a normal stage-zero entry for the submodule.
    When: the submodule is synced.
    Then: the parent index stays exactly as the user left it.
    """
    module = parent / "module"
    _git(parent, "update-index", "--force-remove", "--", "module")
    if conflict:
        _git(module, "fetch", "origin")
        initial = _git(module, "rev-parse", "HEAD")
        target = _git(module, "rev-parse", "origin/master")
        entries = f"160000 {initial} 2\tmodule\n160000 {target} 3\tmodule\n"
        _git(parent, "update-index", "--index-info", data=entries)
    _assert_refused(parent)


def test_deleted_origin_master_blocks_stale_tracking_ref(parent: Path) -> None:
    """Require the canonical branch to be present in the bare origin.

    Given: a newer tracking ref remains after master is removed from origin.
    When: the submodule is synced.
    Then: the stale ref cannot be adopted or staged in the parent.
    """
    module = parent / "module"
    _git(module, "fetch", "origin")
    _git(parent.parent / "origin.git", "update-ref", "-d", "refs/heads/master")
    assert _git(module, "rev-parse", "origin/master") != _git(module, "rev-parse", "HEAD")
    _assert_refused(parent)


def test_unrelated_scratch_file_survives_fast_forward(parent: Path) -> None:
    """Untracked scratch files must neither block a safe update nor be added.

    Given: a submodule with local notes outside the incoming tree.
    When: master advances to the new origin commit.
    Then: the notes remain private and the parent stages only the reviewed pin.
    """
    module = parent / "module"
    notes = module / "notes"
    notes.write_text("local", encoding="utf-8")
    assert sync_submodule(parent, "module")
    assert notes.read_text(encoding="utf-8") == "local"
    assert _git(module, "status", "--porcelain") == "?? notes"
    assert _git(parent, "rev-parse", ":module") == _git(module, "rev-parse", "origin/master")


def test_default_sync_never_contacts_an_extra_remote(
    parent: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The ordinary command must work with a disconnected mirror.

    Given: an extra local remote that does not exist.
    When: the default command runs and then mirror alignment is requested explicitly.
    Then: the local sync succeeds independently and the unavailable mirror is reported.
    """
    monkeypatch.setattr(sync, "_default_root", lambda: parent)
    module = parent / "module"
    _git(module, "remote", "add", "missing", (parent.parent / "missing.git").as_uri())
    assert sync.main([]) == 0
    _assert_canonical(parent)
    assert sync.main(["--align-mirrors"]) == 1
    _assert_canonical(parent)


def test_owner_can_fast_forward_a_lagging_local_mirror(
    parent: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A lagging ancestor needs a normal push regardless of tree differences.

    Given: an isolated file-only mirror of the old default commit.
    When: the operator explicitly requests mirror alignment.
    Then: the local and mirror master both reach the fetched origin commit.
    """
    monkeypatch.setattr(sync, "_default_root", lambda: parent)
    module = parent / "module"
    mirror = parent.parent / "mirror.git"
    _git(module, "init", "--bare", "--initial-branch=master", str(mirror))
    _git(module, "remote", "add", "mirror", mirror.as_uri())
    _git(module, "push", "mirror", "master")
    previous = _git(module, "rev-parse", "HEAD")
    assert sync.main([]) == 0
    assert _git(mirror, "rev-parse", "master") == previous
    assert sync.main(["--align-mirrors"]) == 0
    _assert_canonical(parent)
    assert _git(mirror, "rev-parse", "master") == _git(module, "rev-parse", "HEAD")


def _seed_two_step_conflict_branches(module: Path) -> tuple[str, str]:
    """Create a conflict branch on ``module`` and return ``(first_sha, second_sha)``."""
    _git(module, "fetch", "origin")
    _git(module, "switch", "-c", "side", "HEAD")
    _commit(module, "side-conflict-1")
    first = _git(module, "rev-parse", "HEAD")
    _commit(module, "side-conflict-2")
    second = _git(module, "rev-parse", "HEAD")
    _git(module, "switch", "master")
    _git(module, "merge", "--ff-only", "origin/master")
    return first, second


def _start_active_operation(parent: Path, operation: str) -> tuple[str, str]:
    """Enter one real in-progress Git operation in ``parent / 'module'``.

    Args:
        parent: Disposable parent repository root.
        operation: Operation scenario name.

    Returns:
        Pair ``(marker_name, expected_error_fragment)`` for assertions.
    """
    module = parent / "module"
    if operation == "bisect":
        _git(module, "fetch", "origin")
        old = _git(module, "rev-parse", "HEAD")
        _git(module, "bisect", "start", "origin/master", old)
        assert _git(module, "status", "--porcelain") == ""
        return "BISECT_LOG", "bisect"
    if operation in ("am-dirty", "am-clean"):
        first, _second = _seed_two_step_conflict_branches(module)
        patch_dir = parent.parent / "patches"
        patch_dir.mkdir()
        _git(module, "format-patch", "-1", first, "-o", str(patch_dir))
        patch_file = next(patch_dir.glob("*.patch"))
        _git(module, "reset", "--hard", "HEAD~1")
        _commit(module, "base-conflict")
        _git(module, "reset", "--hard", "HEAD~1")
        _git(module, "fetch", "origin")
        _git(module, "merge", "--ff-only", "origin/master")
        _git_expect_failure(module, "am", str(patch_file))
        if operation == "am-clean":
            _git(module, "checkout", "--", ".")
        return "rebase-apply", "rebase/am"
    if operation == "rebase":
        _seed_two_step_conflict_branches(module)
        _git(module, "switch", "side")
        _git_expect_failure(module, "rebase", "master")
        return "rebase-merge", "rebase"
    if operation == "merge":
        _seed_two_step_conflict_branches(module)
        _git(module, "merge", "--no-commit", "--no-ff", "-X", "ours", "side")
        return "MERGE_HEAD", "merge"
    if operation == "cherry-pick":
        first, _second = _seed_two_step_conflict_branches(module)
        _git_expect_failure(module, "cherry-pick", first)
        return "CHERRY_PICK_HEAD", "cherry-pick"
    if operation == "revert":
        _git(module, "fetch", "origin")
        _git(module, "merge", "--ff-only", "origin/master")
        _commit(module, "edit-tracked-1")
        victim = _git(module, "rev-parse", "HEAD")
        _commit(module, "edit-tracked-2")
        _git_expect_failure(module, "revert", victim)
        return "REVERT_HEAD", "revert"
    first, second = _seed_two_step_conflict_branches(module)
    _git_expect_failure(module, "cherry-pick", first, second)
    _git_path(module, "CHERRY_PICK_HEAD").unlink()
    _git(module, "reset", "--hard", "HEAD")
    return "sequencer", "sequencer"


@pytest.mark.parametrize(
    "operation",
    ["bisect", "am-dirty", "am-clean", "rebase", "merge", "cherry-pick", "revert", "sequencer"],
)
def test_active_git_operations_are_refused_and_preserved(parent: Path, operation: str) -> None:
    """Refuse syncing any submodule with an in-progress Git operation.

    Given: A submodule paused inside a real bisect, am, rebase, merge,
        cherry-pick, revert, or sequencer state.
    When: sync_submodule attempts to sync the busy submodule.
    Then: It fails with SyncError naming the operation, leaving HEAD, branch,
        master, upstream, operation marker, working tree, and parent index intact.
    """
    module = parent / "module"
    marker_name, expected = _start_active_operation(parent, operation)
    marker = _git_path(module, marker_name)
    assert marker.exists()
    marker_snapshot = (
        marker.read_text(encoding="utf-8")
        if marker.is_file()
        else sorted(item.name for item in marker.iterdir())
    )
    with pytest.raises(SyncError, match=expected):
        sync_submodule(parent, "module")
    _assert_refused(parent)
    assert marker.exists()
    after_snapshot = (
        marker.read_text(encoding="utf-8")
        if marker.is_file()
        else sorted(item.name for item in marker.iterdir())
    )
    assert after_snapshot == marker_snapshot


def test_active_bisect_inside_linked_worktree_submodule_is_preserved(parent: Path) -> None:
    """Resolve per-worktree operation markers via ``git rev-parse --git-path``.

    Given: A linked worktree of the parent repository whose initialized
        submodule is paused inside a clean ``git bisect``.
    When: sync_submodule runs against the linked worktree.
    Then: The linked worktree's bisect is detected and refused while HEAD,
        upstream, BISECT_LOG, and the linked parent index stay unchanged.
    """
    linked = parent.parent / "linked-parent"
    _git(parent, "worktree", "add", "-b", "wt/bisect", str(linked), "master")
    _git(linked, "submodule", "update", "--init", "module")
    module = linked / "module"
    _git(module, "fetch", "origin")
    old = _git(module, "rev-parse", "HEAD")
    _git(module, "bisect", "start", "origin/master", old)
    bisect_log = _git_path(module, "BISECT_LOG")
    assert bisect_log.is_file()
    _assert_refused(linked)
    assert bisect_log.is_file()


@pytest.fixture(scope="module")
def polygon_template(tmp_path_factory: pytest.TempPathFactory) -> Path:
    """Build the parent with the optional second submodule once per test process."""
    template = tmp_path_factory.mktemp("polygon-template")
    with pytest.MonkeyPatch.context() as monkeypatch:
        _isolate_git(template, monkeypatch)
        _build_parent_with_polygon(template)
    return template


@pytest.fixture
def polygon_parent(polygon_template: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Give each test its own copy of the parent with both submodules."""
    _isolate_git(tmp_path, monkeypatch)
    return _copy_template(polygon_template, tmp_path)


def _build_parent_with_polygon(tmp_path: Path) -> None:
    """Build a local parent repo declaring ``module`` and optional ``data/polygon``."""
    root = tmp_path / "parent"
    _git(tmp_path, "init", "--initial-branch=master", "parent")
    for name, rel_path in (("module", "module"), ("polygon", "data/polygon")):
        origin = (tmp_path / f"{name}.git").as_uri()
        source = tmp_path / f"{name}-src"
        _git(tmp_path, "init", "--bare", "--initial-branch=master", f"{name}.git")
        _git(tmp_path, "init", "--initial-branch=master", f"{name}-src")
        _commit(source, f"{name}-initial")
        _git(source, "push", origin, "master")
        _git(root, "submodule", "add", f"../{name}.git", rel_path)
    _git(root, "commit", "-m", "Record module and optional polygon pins")
    for name in ("module", "polygon"):
        source = tmp_path / f"{name}-src"
        origin = (tmp_path / f"{name}.git").as_uri()
        _commit(source, f"{name}-reviewed")
        _git(source, "push", origin, "master")


def test_fresh_linked_worktree_skips_absent_polygon_and_syncs_present_modules(
    polygon_parent: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Handle the ``make worktree`` layout where ``data/polygon`` is intentionally absent.

    Given: A parent repo with ``module`` and ``data/polygon`` and a fresh linked
        worktree that initializes only ``module`` (mirroring ``make worktree``).
    When: ``main`` runs in default mode and with ``--align-mirrors``.
    Then: The absent optional ``data/polygon`` is visibly skipped without error,
        its parent pin stays intact, and ``module`` is synced.
    """
    primary = polygon_parent
    linked = tmp_path / "wt-fresh"
    _git(primary, "worktree", "add", "-b", "wt/fresh", str(linked), "master")
    _git(linked, "submodule", "update", "--init", "module")
    polygon_pin_before = _git(linked, "ls-files", "--stage", "data/polygon")
    monkeypatch.setattr(sync, "_default_root", lambda: linked)

    assert sync.main([]) == 0
    out = capsys.readouterr().out
    assert "data/polygon: skipped (optional in linked worktree, not initialised)" in out
    assert _git(linked, "ls-files", "--stage", "data/polygon") == polygon_pin_before
    module_tip = _git(tmp_path / "module.git", "rev-parse", "refs/heads/master")
    assert _git(linked, "ls-files", "--stage", "module") == f"160000 {module_tip} 0\tmodule"
    assert sync.main(["--align-mirrors"]) == 0


def test_initialised_optional_polygon_syncs_in_a_linked_worktree(
    polygon_parent: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Sync the optional submodule as soon as a linked worktree has it.

    Given: A linked worktree with both ``module`` and ``data/polygon`` initialised.
    When: ``main`` runs in default mode.
    Then: The parent pin of ``data/polygon`` moves to its origin's tip.
    """
    linked = tmp_path / "wt-fresh"
    _git(polygon_parent, "worktree", "add", "-b", "wt/fresh", str(linked), "master")
    _git(linked, "submodule", "update", "--init", "module", "data/polygon")
    monkeypatch.setattr(sync, "_default_root", lambda: linked)
    assert sync.main([]) == 0
    polygon_tip = _git(tmp_path / "polygon.git", "rev-parse", "refs/heads/master")
    assert (
        _git(linked, "ls-files", "--stage", "data/polygon")
        == f"160000 {polygon_tip} 0\tdata/polygon"
    )


def test_missing_required_submodule_fails_in_a_linked_worktree(
    polygon_parent: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Fail for a required submodule and skip only the optional one.

    Given: A linked worktree without any initialised submodule.
    When: ``main`` runs in default mode.
    Then: It fails for ``module`` and reports ``data/polygon`` as skipped.
    """
    primary = polygon_parent
    missing_req = tmp_path / "wt-missing-req"
    _git(primary, "worktree", "add", "-b", "wt/missing-req", str(missing_req), "master")
    monkeypatch.setattr(sync, "_default_root", lambda: missing_req)
    assert sync.main([]) == 1
    out_req = capsys.readouterr().out
    assert "module: unresolved (submodule is not initialised)" in out_req
    assert "data/polygon: skipped (optional in linked worktree, not initialised)" in out_req


def test_partially_initialised_checkout_remains_actionable(
    polygon_parent: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    """Never take a damaged optional checkout for an absent one.

    Given: A linked worktree whose ``data/polygon`` holds a stray file or a broken ``.git``.
    When: ``main`` runs in default mode.
    Then: It fails each time and names the partially initialised checkout.
    """
    primary = polygon_parent
    partial_wt = tmp_path / "wt-partial"
    _git(primary, "worktree", "add", "-b", "wt/partial", str(partial_wt), "master")
    _git(partial_wt, "submodule", "update", "--init", "module")
    (partial_wt / "data" / "polygon" / "stray.txt").write_text("partial", encoding="utf-8")
    monkeypatch.setattr(sync, "_default_root", lambda: partial_wt)
    assert sync.main([]) == 1
    assert "data/polygon: unresolved (submodule checkout is partially initialised)" in (
        capsys.readouterr().out
    )

    (partial_wt / "data" / "polygon" / "stray.txt").unlink()
    (partial_wt / "data" / "polygon" / ".git").write_text(
        "gitdir: /nonexistent/broken/gitdir\n", encoding="utf-8"
    )
    assert sync.main([]) == 1
    assert "data/polygon: unresolved (submodule checkout is partially initialised)" in (
        capsys.readouterr().out
    )


def test_primary_checkout_skips_polygon_only_when_excluded(
    polygon_parent: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    """Require every submodule in the primary checkout unless it is excluded.

    Given: A primary checkout without ``data/polygon``.
    When: ``main`` runs without and with ``--exclude data/polygon``.
    Then: The first run fails, and the second one succeeds and reports the exclusion.
    """
    primary = polygon_parent
    _git(primary, "submodule", "deinit", "-f", "data/polygon")
    monkeypatch.setattr(sync, "_default_root", lambda: primary)
    assert sync.main([]) == 1
    assert "data/polygon: unresolved (submodule is not initialised)" in capsys.readouterr().out
    assert sync.main(["--exclude", "data/polygon"]) == 0
    assert "data/polygon: skipped (excluded)" in capsys.readouterr().out


def test_stale_mirror_tracking_ref_fails_closed_until_manually_refreshed(
    parent: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Refuse to overwrite a rewritten mirror tracking ref automatically.

    Given: A local mirror whose ``master`` was rewritten with an equivalent tree
        after this checkout already recorded the old mirror SHA in
        ``refs/remotes/mirror/master``.
    When: ``--align-mirrors`` runs before and after explicitly refreshing the
        stale tracking ref.
    Then: The first run fails closed without pushing, and after manual tracking
        ref refresh ``--align-mirrors`` succeeds cleanly.
    """
    monkeypatch.setattr(sync, "_default_root", lambda: parent)
    module = parent / "module"
    mirror = parent.parent / "mirror.git"
    _git(module, "init", "--bare", "--initial-branch=master", str(mirror))
    _git(module, "remote", "add", "mirror", mirror.as_uri())
    _git(module, "push", "mirror", "master")
    _git(module, "fetch", "mirror")

    rewritten = parent.parent / "rewritten"
    _git(parent.parent, "clone", (parent.parent / "origin.git").as_uri(), str(rewritten))
    _git(rewritten, "checkout", "--orphan", "squashed")
    _git(rewritten, "commit", "-m", "squashed equivalent tree")
    _git(rewritten, "push", "--force", mirror.as_uri(), "squashed:refs/heads/master")
    mirror_tip = _git(mirror, "rev-parse", "refs/heads/master")

    assert sync.main([]) == 0
    assert sync.main(["--align-mirrors"]) == 1
    assert _git(mirror, "rev-parse", "refs/heads/master") == mirror_tip

    _git(module, "update-ref", "-d", "refs/remotes/mirror/master")
    assert sync.main(["--align-mirrors"]) == 0
    assert _git(mirror, "rev-parse", "refs/heads/master") == _git(module, "rev-parse", "HEAD")
