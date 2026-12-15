"""Exercise submodule branch, tracking and gitlink repairs against local Git repositories."""

import os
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


@pytest.fixture
def parent(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    """Pin a genuine submodule, then advance only its local bare origin."""
    _isolate_git(tmp_path, monkeypatch)
    source = tmp_path / "source"
    root = tmp_path / "parent"
    origin = (tmp_path / "origin.git").as_uri()
    _git(tmp_path, "init", "--bare", "--initial-branch=master", "origin.git")
    _git(tmp_path, "init", "--initial-branch=master", "source")
    _commit(source, "initial")
    _git(source, "push", origin, "master")
    _git(tmp_path, "init", "--initial-branch=master", "parent")
    _git(root, "submodule", "add", origin, "module")
    _git(root, "commit", "-m", "Record the initial gitlink")
    (source / "incoming").write_text("upstream", encoding="utf-8")
    _git(source, "add", "incoming")
    _commit(source, "reviewed")
    _git(source, "push", origin, "master")
    return root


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


def _assert_refused(parent: Path) -> None:
    """Require a refusal that preserves the checkout, both indexes and local work."""
    module = parent / "module"
    branch = _git(module, "branch", "--show-current")
    head = _git(module, "rev-parse", "HEAD")
    master = _git(module, "rev-parse", "refs/heads/master")
    status = _git(module, "status", "--porcelain")
    index = _git(module, "ls-files", "--stage")
    parent_index = _git(parent, "ls-files", "--stage")
    with pytest.raises(SyncError):
        sync_submodule(parent, "module")
    assert _git(module, "branch", "--show-current") == branch
    assert _git(module, "rev-parse", "HEAD") == head
    assert _git(module, "rev-parse", "refs/heads/master") == master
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
