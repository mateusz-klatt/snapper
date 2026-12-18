"""Track reviewed origin/master commits in submodules and stage their gitlinks.

The parent index and each checkout are independent. A clean checkout may
already have the reviewed commit while the index still pins an older one.
Only advance a safe local master and leave any feature branch, unique
commit or conflicting staged pin for its owner to resolve.

The parent commit remains a separate review step. Only the owner can
request mirror synchronization explicitly through --align-mirrors.
"""

import argparse
import subprocess
from collections.abc import Sequence
from pathlib import Path
from typing import Final

_GITMODULES: Final = ".gitmodules"
_CANONICAL_REMOTE: Final = "origin"
_BRANCH: Final = "master"
_LOCAL_REF: Final = f"refs/heads/{_BRANCH}"
_REMOTE_REF: Final = f"refs/remotes/{_CANONICAL_REMOTE}/{_BRANCH}"
_OPTIONAL_WORKTREE_SUBMODULES: Final = frozenset({"data/polygon"})
_ACTIVE_OPERATION_MARKERS: Final[tuple[tuple[str, str], ...]] = (
    ("BISECT_START", "bisect"),
    ("BISECT_LOG", "bisect"),
    ("rebase-apply", "rebase/am"),
    ("rebase-merge", "rebase"),
    ("MERGE_HEAD", "merge"),
    ("CHERRY_PICK_HEAD", "cherry-pick"),
    ("REVERT_HEAD", "revert"),
    ("sequencer", "sequencer"),
)


class SyncError(RuntimeError):
    """A module could not be aligned safely or its final state could not be verified."""


def _default_root() -> Path:
    """Return the repository root (this script lives in ``<root>/scripts``)."""
    return Path(__file__).resolve().parent.parent


def _git(root: Path, *args: str) -> tuple[int, str]:
    """Run one git command and capture its trimmed stdout.

    Args:
        root: Working directory to run in.
        *args: Git arguments, excluding the executable itself.

    Returns:
        The exit status and the captured stdout with trailing whitespace removed.
    """
    completed = subprocess.run(
        ["git", *args], cwd=root, check=False, capture_output=True, text=True
    )
    return completed.returncode, completed.stdout.strip()


def _checked(root: Path, *args: str) -> str:
    """Require a successful command without printing arbitrary remote diagnostics."""
    status, output = _git(root, *args)
    if status:
        raise SyncError(f"git {args[0]} failed (exit {status})")
    return output


def submodule_paths(gitmodules_text: str) -> list[str]:
    """Return the declared submodule paths in declaration order.

    Args:
        gitmodules_text: Full text of a ``.gitmodules`` file.

    Returns:
        Submodule paths relative to the repository root.
    """
    paths: list[str] = []
    for line in gitmodules_text.splitlines():
        stripped = line.strip()
        if stripped.startswith("path"):
            _, _, value = stripped.partition("=")
            candidate = value.strip()
            if candidate:
                paths.append(candidate)
    return paths


def trees_match(root: Path, left: str, right: str) -> bool:
    """Report whether two commits have byte-identical trees.

    Args:
        root: Submodule working directory.
        left: First commit-ish.
        right: Second commit-ish.

    Returns:
        ``True`` when a diff between the two commits is empty.
    """
    status, output = _git(root, "diff", "--stat", left, right)
    return status == 0 and not output


def mirror_remotes(root: Path) -> list[str]:
    """Return every configured remote except the canonical one.

    Args:
        root: Submodule working directory.

    Returns:
        Sorted mirror remote names.
    """
    output = _checked(root, "remote")
    return sorted(name for name in output.splitlines() if name and name != _CANONICAL_REMOTE)


def _align_one_mirror(root: Path, remote: str, target: str) -> None:
    """Fast-forward a mirror or use a pinned lease for an equivalent squash only."""
    ref = f"refs/remotes/{remote}/{_BRANCH}"
    _checked(
        root,
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-recurse-submodules",
        "--",
        remote,
        f"{_LOCAL_REF}:{ref}",
    )
    head = _commit(root, ref)
    if head == target:
        return
    options: list[str] = []
    if not _is_ancestor(root, head, target):
        if _is_ancestor(root, target, head) or not trees_match(root, head, target):
            raise SyncError("mirror has newer or divergent content")
        options.append(f"--force-with-lease={_LOCAL_REF}:{head}")
    _checked(root, "push", "--quiet", *options, "--", remote, f"{target}:{_LOCAL_REF}")


def _align_mirrors(root: Path, path: str, target: str) -> None:
    """Report each configured mirror that could not be aligned at the owner's request."""
    failed: list[str] = []
    for remote in mirror_remotes(root):
        try:
            _align_one_mirror(root, remote, target)
        except SyncError as exc:
            print(f"  {path}: {remote}: {exc}")
            failed.append(remote)
    if failed:
        raise SyncError(f"unresolved mirrors: {', '.join(failed)}")


def _commit(root: Path, ref: str) -> str:
    """Resolve a commit and reject an empty result."""
    commit = _checked(root, "rev-parse", "--verify", f"{ref}^{{commit}}")
    if not commit:
        raise SyncError(f"cannot resolve {ref}")
    return commit


def _is_ancestor(root: Path, left: str, right: str) -> bool:
    """Distinguish a negative ancestry check from missing or unreadable history."""
    status, _ = _git(root, "merge-base", "--is-ancestor", left, right)
    if status not in (0, 1):
        raise SyncError(f"cannot verify ancestry of {left[:12]} and {right[:12]}")
    return status == 0


def _resolve_git_path(root: Path, raw: str) -> Path:
    """Resolve a path reported by ``git rev-parse`` against ``root``."""
    candidate = Path(raw)
    return candidate if candidate.is_absolute() else root / candidate


def _require_no_active_operation(root: Path) -> None:
    """Refuse to touch a repository with an in-progress Git state machine."""
    args: list[str] = ["rev-parse"]
    for marker, _label in _ACTIVE_OPERATION_MARKERS:
        args.extend(("--git-path", marker))
    lines = _checked(root, *args).splitlines()
    if len(lines) != len(_ACTIVE_OPERATION_MARKERS):
        raise SyncError("cannot inspect active git operation state")
    for (_marker, label), raw in zip(_ACTIVE_OPERATION_MARKERS, lines, strict=True):
        if _resolve_git_path(root, raw).exists():
            raise SyncError(f"submodule has an active git {label} operation")


def _is_cleanly_uninitialised(sub_root: Path) -> bool:
    """Return True only when ``sub_root`` lacks ``.git`` and holds no partial files."""
    if (sub_root / ".git").exists():
        return False
    if not sub_root.exists():
        return True
    return sub_root.is_dir() and not any(sub_root.iterdir())


def _require_initialised_checkout(sub_root: Path) -> None:
    """Require a complete Git work tree rooted at ``sub_root``."""
    if not (sub_root / ".git").exists():
        if _is_cleanly_uninitialised(sub_root):
            raise SyncError("submodule is not initialised")
        raise SyncError("submodule checkout is partially initialised")
    status, toplevel = _git(sub_root, "rev-parse", "--show-toplevel")
    if status or not toplevel or Path(toplevel).resolve() != sub_root.resolve():
        raise SyncError("submodule checkout is partially initialised")


def _is_linked_worktree(root: Path) -> bool:
    """Return True when ``root`` is a linked worktree rather than the primary checkout."""
    lines = _checked(root, "rev-parse", "--git-dir", "--git-common-dir").splitlines()
    if len(lines) != 2:
        raise SyncError("cannot inspect parent worktree layout")
    return (
        _resolve_git_path(root, lines[0]).resolve() != _resolve_git_path(root, lines[1]).resolve()
    )


def _parse_exclusions(declared: Sequence[str], excluded: Sequence[str]) -> frozenset[str]:
    """Validate explicit ``--exclude`` entries against declared ``.gitmodules`` paths."""
    declared_set = set(declared)
    unknown = sorted(path for path in excluded if path not in declared_set)
    if unknown:
        raise SyncError(f"unknown excluded submodule(s): {', '.join(unknown)}")
    return frozenset(excluded)


def _skip_reason(
    root: Path,
    path: str,
    excluded: frozenset[str],
    linked_worktree: bool,
) -> str | None:
    """Return an explicit skip reason when a module is excluded or optional in a worktree."""
    if path in excluded:
        return "excluded"
    if (
        linked_worktree
        and path in _OPTIONAL_WORKTREE_SUBMODULES
        and _is_cleanly_uninitialised(root / path)
    ):
        return "optional in linked worktree, not initialised"
    return None


def _require_clean(root: Path) -> None:
    """Check tracked changes, letting Git preserve unrelated untracked files."""
    if _checked(root, "status", "--porcelain", "--untracked-files=no", "--ignore-submodules=none"):
        raise SyncError("submodule has local changes")


def _on_master(root: Path) -> bool:
    """Return False for detached HEAD and refuse any active feature branch."""
    status, branch = _git(root, "symbolic-ref", "--quiet", "HEAD")
    if status == 1:
        return False
    if status or branch != _LOCAL_REF:
        raise SyncError(f"cannot move active branch {branch or 'unknown'}")
    return True


def _attach_master(root: Path, target: str) -> None:
    """Attach an existing fast-forwardable master or create it at the fetched commit."""
    status, master = _git(root, "rev-parse", "--verify", "--quiet", _LOCAL_REF)
    if status == 1:
        _checked(root, "switch", "--quiet", "--no-overwrite-ignore", "--create", _BRANCH, target)
        return
    if status or not _is_ancestor(root, master, target):
        raise SyncError("local master has unmerged or unreadable work")
    _checked(root, "switch", "--quiet", "--no-overwrite-ignore", "--no-guess", _BRANCH)


def _upstream(root: Path) -> str:
    """Read the full upstream ref, including an empty value for an untracked master."""
    return _checked(root, "for-each-ref", "--format=%(upstream)", _LOCAL_REF)


def _verify_checkout(root: Path, target: str) -> None:
    """Verify the actual branch, tip, tracking configuration and fetched ref."""
    _require_no_active_operation(root)
    _require_clean(root)
    if not _on_master(root) or _commit(root, "HEAD") != target:
        raise SyncError("checkout did not reach master at the fetched commit")
    if _upstream(root) != _REMOTE_REF or _commit(root, _REMOTE_REF) != target:
        raise SyncError("origin/master moved or upstream configuration is incorrect")


def _checkout_target(root: Path, target: str) -> None:
    """Keep local work intact and finish on a tracking master even at the same SHA."""
    _require_no_active_operation(root)
    _require_clean(root)
    attached = _on_master(root)
    current = _commit(root, "HEAD")
    if not _is_ancestor(root, current, target):
        raise SyncError("HEAD contains commits absent from origin/master")
    if not attached:
        _attach_master(root, target)
    if _commit(root, "HEAD") != target:
        _checked(
            root, "merge", "--quiet", "--ff-only", "--no-autostash", "--no-overwrite-ignore", target
        )
    if _upstream(root) != _REMOTE_REF:
        _checked(root, "branch", f"--set-upstream-to={_REMOTE_REF}", _BRANCH)
    _verify_checkout(root, target)


def _parent_pins(root: Path, path: str) -> tuple[str, str]:
    """Read exactly one committed gitlink and one unconflicted stage-zero gitlink."""
    committed = _checked(root, "ls-tree", "-z", "HEAD", "--", path)
    staged = _checked(root, "ls-files", "--stage", "-z", "--", path)
    head, _, head_path = committed.partition("\t")
    index, _, staged_path = staged.partition("\t")
    if head_path != path + "\0" or not head.startswith("160000 commit "):
        raise SyncError("missing or invalid gitlink in parent HEAD")
    if staged_path != path + "\0" or not index.startswith("160000 ") or not index.endswith(" 0"):
        raise SyncError("missing, unmerged or invalid gitlink in parent index")
    return head.removeprefix("160000 commit "), index.removeprefix("160000 ").removesuffix(" 0")


def _require_safe_pin(root: Path, pins: tuple[str, str], target: str) -> None:
    """Allow a committed ancestor or equivalent squash, never a newer or staged pin."""
    committed, staged = pins
    if staged not in {committed, target}:
        raise SyncError("parent index contains a different staged gitlink")
    if committed == target or _is_ancestor(root, committed, target):
        return
    if _is_ancestor(root, target, committed) or not trees_match(root, committed, target):
        raise SyncError("parent pin is newer than or diverges from origin/master")


def sync_submodule(root: Path, path: str) -> bool:
    """Sync one clean submodule and its parent gitlink to reviewed master.

    Args:
        root: Parent repository root.
        path: Submodule path relative to the root.

    Returns:
        True only when this call staged a different gitlink.

    Raises:
        SyncError: A local change, ambiguous state or failed Git operation blocked sync.
    """
    sub_root = root / path
    _require_initialised_checkout(sub_root)
    _require_no_active_operation(sub_root)
    pins = _parent_pins(root, path)
    _checked(
        sub_root,
        "fetch",
        "--quiet",
        "--no-tags",
        "--no-recurse-submodules",
        _CANONICAL_REMOTE,
        f"{_LOCAL_REF}:{_REMOTE_REF}",
    )
    target = _commit(sub_root, _REMOTE_REF)
    _require_safe_pin(sub_root, pins, target)
    _checkout_target(sub_root, target)
    _verify_checkout(sub_root, target)
    if _parent_pins(root, path) != pins:
        raise SyncError("parent gitlink moved during sync")
    if pins[1] == target:
        print(f"  {path}: master tracks origin/master at {target[:12]}, gitlink current")
        return False
    _checked(root, "add", "--", path)
    if _parent_pins(root, path) != (pins[0], target):
        raise SyncError("parent gitlink changed or was not staged at the fetched commit")
    _verify_checkout(sub_root, target)
    print(f"  {path}: gitlink {pins[1][:12]} -> {target[:12]}")
    return True


def _build_parser() -> argparse.ArgumentParser:
    """Build the command line argument parser for gitlink synchronization."""
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument(
        "--align-mirrors",
        action="store_true",
        help="Owner only. Fetch and push configured mirrors, which may use SSH.",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATH",
        help="Explicitly skip a declared submodule path (repeatable).",
    )
    return parser


def _sync_one_entry(root: Path, path: str, *, align_mirrors: bool) -> bool:
    """Sync one module and optionally align its configured mirrors."""
    changed = sync_submodule(root, path)
    if align_mirrors:
        sub_root = root / path
        target = _parent_pins(root, path)[1]
        _verify_checkout(sub_root, target)
        _align_mirrors(sub_root, path, target)
    return changed


def main(argv: Sequence[str] | None = None) -> int:
    """Sync every declared module and report an incomplete sweep to the caller.

    Args:
        argv: Optional command line arguments for an isolated invocation.

    Returns:
        Zero if all requested operations succeeded, otherwise one.
    """
    options = _build_parser().parse_args(argv)
    root = _default_root()
    gitmodules = root / _GITMODULES
    if not gitmodules.is_file():
        print("sync-gitlinks: no .gitmodules")
        return 1
    declared = submodule_paths(gitmodules.read_text(encoding="utf-8"))
    try:
        excluded = _parse_exclusions(declared, options.exclude)
        linked_worktree = _is_linked_worktree(root)
    except SyncError as exc:
        print(f"sync-gitlinks: {exc}")
        return 1
    print("sync-gitlinks: pointing submodule gitlinks at origin/master")
    changed = 0
    skipped = 0
    unresolved = 0
    for path in declared:
        reason = _skip_reason(root, path, excluded, linked_worktree)
        if reason is not None:
            skipped += 1
            print(f"  {path}: skipped ({reason})")
            continue
        try:
            if _sync_one_entry(root, path, align_mirrors=options.align_mirrors):
                changed += 1
        except (SyncError, OSError) as exc:
            unresolved += 1
            print(f"  {path}: unresolved ({exc})")
    if changed:
        print(f"sync-gitlinks: {changed} gitlink(s) restaged for review")
    if skipped:
        print(f"sync-gitlinks: {skipped} module(s) skipped")
    if unresolved:
        print(f"sync-gitlinks: {unresolved} unresolved module(s), review git status")
        return 1
    print("sync-gitlinks: all gitlinks and tracking branches verified")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
