"""Fail the build if anything but the plan emitter claims a protective close.

``TradeCommandSubmission.system_protective_close`` tells the caps enforcer that
a reduce-only order was emitted BY THE SYSTEM for a plan it owns, and may
therefore proceed for a principal with no caps row. Refusing a triggered
bracket leg or a trailing stop would leave an open position on the market in
order to enforce a limit that governs opening — worse than the outcome the
limit exists to prevent.

That admission rests entirely on provenance, and provenance is only worth
something while it has exactly one source. The field must never be set from a
transport a caller speaks: the caller's own ``reduce_only`` is an assertion of
intent, which the executor already refuses to trust without authoritative
position truth. Trusting it here would reintroduce that defect one layer up.

So this check counts the places that set the field and refuses anything but
one, in the sanctioned function. It is the same shape as the trust-grant
scanner, for the same reason: a rule that says "only here" is a phrase until
something enforces the "only".
"""

import ast
from pathlib import Path
from typing import Final

SCAN_ROOT: Final[str] = "src/snapper"
FIELD: Final[str] = "system_protective_close"
SANCTIONED_MODULE: Final[str] = "src/snapper/application/plans/service.py"
SANCTIONED_FUNCTION: Final[str] = "_emit_trade_command"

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


def _enclosing_function(tree: ast.Module, lineno: int) -> str:
    """Name the innermost function containing a line.

    Args:
        tree: Parsed module.
        lineno: Line to locate.

    Returns:
        The function name, or ``"<module>"`` at module level.
    """
    best = "<module>"
    best_start = -1
    for node in ast.walk(tree):
        if not isinstance(node, ast.FunctionDef | ast.AsyncFunctionDef):
            continue
        end = node.end_lineno or node.lineno
        if node.lineno <= lineno <= end and node.lineno > best_start:
            best, best_start = node.name, node.lineno
    return best


def _assignments(path: Path, tree: ast.Module) -> list[tuple[int, str]]:
    """Find every place the field is given a value.

    Args:
        path: File being scanned.
        tree: Parsed module.

    Returns:
        ``(lineno, enclosing function)`` per assignment, covering both the
        keyword-argument form used when constructing the submission and a
        plain attribute assignment.
    """
    found: list[tuple[int, str]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.keyword) and node.arg == FIELD:
            found.append((node.value.lineno, _enclosing_function(tree, node.value.lineno)))
        if isinstance(node, ast.Assign):
            for target in node.targets:
                if isinstance(target, ast.Attribute) and target.attr == FIELD:
                    found.append((node.lineno, _enclosing_function(tree, node.lineno)))
    return found


def main() -> int:
    """Require exactly one sanctioned setter for the protective-close provenance.

    Returns:
        ``0`` when clean, ``1`` when a violation was found.
    """
    setters: list[tuple[str, int, str]] = []
    for path in _python_files():
        source = path.read_text(encoding="utf-8")
        if FIELD not in source:
            continue
        tree = ast.parse(source, filename=str(path))
        for lineno, function in _assignments(path, tree):
            setters.append((path.as_posix(), lineno, function))

    violations: list[Violation] = []
    for where, lineno, function in setters:
        if where != SANCTIONED_MODULE or function != SANCTIONED_FUNCTION:
            violations.append((where, lineno, f"{FIELD} set in {function}()"))
    if len(setters) != 1:
        violations.append(("", 0, f"expected exactly one setter of {FIELD}, found {len(setters)}"))

    if not violations:
        return 0
    print(f"check-protective-close-provenance: {len(violations)} problem(s)")
    for where, lineno, what in sorted(violations):
        location = f"{where}:{lineno}" if where else "(project)"
        print(f"  {location}: {what}")
    print(f"  {FIELD} may only be set by {SANCTIONED_MODULE}")
    print(f"  {SANCTIONED_FUNCTION}(), which no caller-facing transport reaches.")
    print("  A caller's own reduce_only is an assertion of intent, not proof of")
    print("  reduction; the executor already refuses to trust it without")
    print("  authoritative position truth, and this admission would undo that.")
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
