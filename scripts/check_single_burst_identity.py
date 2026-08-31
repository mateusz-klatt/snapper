"""Fail the build when a health burst is spelled by hand instead of asked for.

A watchdog republishes a finding a few times so a dropped frame does not lose
it. That repetition is ONE observation, and every frame of it must carry the
same evaluation identity, or the alert rule downstream counts frames and a
single observation satisfies a gate asking for three independent ones.

Stamping the identity inside each watchdog was tried and failed in the way
duplicated rules always fail: two of three emitters were stamped, the third was
missed, and the defect survived on the emitter carrying the largest measured
share of the noise. The three copies of the loop had already drifted far enough
to spell their own spacing constant two different ways.

So the loop is handed out with the identity by
:func:`snapper.application.health.burst.burst_frames`, and this check refuses
any module that builds a burst itself. It looks for the two shapes that
constitute building one: declaring a frame-count constant, and sleeping inside
a loop that publishes heartbeats.

WHAT THIS DOES NOT PROVE. Two recognised spellings are two routes closed, not a
proof that none remains. A ``while`` loop, a comprehension or ``gather``, a
wrapper one call away, or a repeat with no sleep between frames would each pass
this check today. The second shape exists only because the first was
insufficient — a constant-only search reported three emitters when there were
four — so the honest reading of a clean run is that the two known routes are
shut, and the count of routes is not known to be two.

The scan is per LOOP, deliberately, not per module. An earlier version skipped a
whole file as soon as the text ``burst_frames`` appeared anywhere in it, which
every compliant emitter satisfies with its own import line — so a module could
iterate the helper in one function, hand-roll a burst in another, and pass. The
skip was also worth nothing: with it removed, no compliant emitter trips the loop
detector, because the sleep lives inside the helper rather than in the caller's
loop body.

The HELPER MODULE ITSELF is scanned for rogue loops, and only exempted from the
constant check. It has to declare the burst constants — that is its job — but it
has no licence to hand-roll a SECOND burst beside the sanctioned one. Exempting
the whole file left the one module most likely to grow another burst loop as the
only place the gate could not see. :func:`burst_frames` is not caught by that
scan because it yields an identity rather than constructing a frame, so the
exemption bought nothing except the blind spot.

Its scope test is also skipped, and that is the second half of the same point.
The helper does not import ``heartbeat_topic`` — it hands out identities, not
topics — so the ordinary "does this module publish heartbeats" filter drops it
before the loop scan is ever reached. Deciding ``is_helper`` BEFORE that filter
is what makes the exemption narrow rather than total.
"""

import ast
from pathlib import Path
from typing import Final

SCAN_ROOT: Final[str] = "src/snapper"
HELPER_MODULE: Final[str] = "src/snapper/application/health/burst.py"
BANNED_CONSTANT_MARKERS: Final[tuple[str, ...]] = ("BURST_FRAME_COUNT", "BURST_FRAME_SPACING")
HEARTBEAT_MARKER: Final[str] = "heartbeat_topic"
FRAME_TYPE: Final[str] = "HeartbeatData"
HELPER_CALL: Final[str] = "burst_frames"

Violation = tuple[str, int, str]


def _python_files() -> list[Path]:
    """Every Python source file in scope.

    Returns:
        Sorted paths, so the report is stable between runs.
    """
    return sorted(
        path
        for path in Path(SCAN_ROOT).rglob("*.py")
        if "__pycache__" not in path.parts and "migrations" not in path.parts
    )


def _declares_burst_constant(tree: ast.Module) -> list[tuple[int, str]]:
    """Find module-level constants that name a burst shape.

    Args:
        tree: Parsed module.

    Returns:
        ``(lineno, name)`` per offending declaration.
    """
    found: list[tuple[int, str]] = []
    for node in tree.body:
        targets: list[ast.expr] = []
        if isinstance(node, ast.Assign):
            targets = list(node.targets)
        elif isinstance(node, ast.AnnAssign):
            targets = [node.target]
        for target in targets:
            if not isinstance(target, ast.Name):
                continue
            if any(marker in target.id for marker in BANNED_CONSTANT_MARKERS):
                found.append((node.lineno, target.id))
    return found


def _publishes_heartbeats(source: str) -> bool:
    """Whether the module is a heartbeat emitter at all.

    Args:
        source: File text.

    Returns:
        ``True`` when the module names the heartbeat topic builder.
    """
    return HEARTBEAT_MARKER in source


def _sleeps_in_a_loop(tree: ast.Module) -> list[int]:
    """Find a loop that both SLEEPS and PUBLISHES a heartbeat — a hand-rolled burst.

    Both conditions are required, and the first draft of this check demanded
    only the sleep. It fired on four retry and backoff loops in modules that
    merely mention the heartbeat topic, which is the kind of noise that gets a
    gate switched off rather than obeyed. A burst is specifically a loop that
    republishes the same observation, so the loop body has to construct the
    frame.

    Args:
        tree: Parsed module.

    Returns:
        The line of each offending sleep.
    """
    found: list[int] = []
    for loop in ast.walk(tree):
        if not isinstance(loop, ast.For | ast.AsyncFor):
            continue
        sleeps: list[int] = []
        builds_frame = False
        for node in ast.walk(loop):
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Name):
                if node.func.id == FRAME_TYPE:
                    builds_frame = True
            if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
                if node.func.attr == "sleep":
                    sleeps.append(node.lineno)
        if builds_frame:
            found.extend(sleeps)
    return found


def main() -> int:
    """Refuse any module that builds a heartbeat burst instead of asking for one.

    Returns:
        ``0`` when clean, ``1`` when a violation was found.
    """
    violations: list[Violation] = []
    for path in _python_files():
        source = path.read_text(encoding="utf-8")
        is_helper = path.as_posix() == HELPER_MODULE
        if not is_helper and not _publishes_heartbeats(source):
            continue
        tree = ast.parse(source, filename=str(path))
        if not is_helper:
            for lineno, name in _declares_burst_constant(tree):
                violations.append(
                    (path.as_posix(), lineno, f"declares its own burst constant {name}")
                )
        for lineno in _sleeps_in_a_loop(tree):
            violations.append(
                (path.as_posix(), lineno, "sleeps inside a loop without using burst_frames()")
            )
    if not violations:
        return 0
    print(f"check-single-burst-identity: {len(violations)} hand-rolled burst(s)")
    for where, lineno, what in sorted(violations):
        print(f"  {where}:{lineno}: {what}")
    print("  Every frame of one burst must carry one evaluation identity. Iterate")
    print(f"  {HELPER_CALL}() from {HELPER_MODULE}, which hands out the loop and the")
    print("  identity together, so a burst cannot be published without one.")
    print("  SCOPE, stated rather than implied: the check is per LOOP, not per module —")
    print("  a file may iterate the helper in one function and still be refused for a")
    print("  hand-rolled loop in another. It recognises exactly TWO spellings")
    print("  of a hand-rolled burst — a module-level frame-count constant, and a `for`")
    print("  loop that both sleeps and builds a HeartbeatData. A `while`, a comprehension")
    print("  or gather, a helper one call away, or a repeat with no sleep would all pass")
    print("  it. Those are not hypothetical: the fourth emitter this check found was")
    print("  invisible to a constant-only search, which is why a second shape exists at")
    print("  all. Treat a clean run as two known routes closed, not as proof that a")
    print("  burst cannot be written by hand.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
