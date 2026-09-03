"""Fail the build if anything but the plan emitter claims a protective close.

``TradeCommandSubmission.system_protective_close`` tells the caps enforcer that
a reduce-only order was emitted BY THE SYSTEM for a plan it owns, and may
therefore proceed regardless of the acting principal's caps. Refusing a
triggered bracket leg or a trailing stop would leave an open position on the
market in order to enforce a limit that governs opening — worse than the
outcome the limit exists to prevent.

That admission rests entirely on provenance, and provenance is only worth
something while it has exactly one source. The field must never be set from a
transport a caller speaks: the caller's own ``reduce_only`` is an assertion of
intent, which the executor already refuses to trust without authoritative
position truth. Trusting it here would reintroduce that defect one layer up.

So this check counts the places that set the field and refuses anything but
one, in the sanctioned scope. It is the same shape as the trust-grant scanner,
for the same reason: a rule that says "only here" is a phrase until something
enforces the "only".

Four things an earlier revision of this scanner could not see, each of which
let a second setter through while the build stayed green:

    An IMPOSTOR sharing the name. Scope was compared as a bare function name,
    so deleting the real setter and adding any other ``_emit_trade_command`` in
    the same module — a nested function, or a method on a second class — passed
    with the count still at one. Scope is now the QUALIFIED path
    (``PlanExecutorService._emit_trade_command``), and the sanctioned
    definition must also be a method of the sanctioned class rather than a
    function nested anywhere inside it.

    A POSITIONAL argument. ``TradeCommandSubmission`` is a plain frozen
    dataclass, not ``kw_only``, so the field can be supplied as the twelfth
    positional argument with no ``ast.keyword`` node to find. The index is read
    from the dataclass itself at scan time rather than hard-coded, so field
    reordering cannot silently retire the check.

    A ``**`` UNPACKING. ``TradeCommandSubmission(**payload)`` hides every field
    name behind a value the scanner cannot evaluate. Absence of proof is not
    proof of absence, so an unpacking into the submission constructor or into
    ``dataclasses.replace`` counts as a setter and must justify itself.

    A FROZEN-DATACLASS BYPASS. ``object.__setattr__(sub, "system_...", True)``
    defeats ``frozen=True`` and looks nothing like an assignment.

The scan root was also only ``src/snapper``, which left ``proprietary/src``,
the delegate integration and ``scripts`` — all first-party, all inside the
coverage source — free to set the field unobserved.

A ``**`` unpacking is refused even INSIDE the sanctioned scope, which the other
channels are not. The distinction is whether the field NAME survives into the
source: a positional argument or a setattr can be located and read, while an
unpacking hides which fields a mapping carries, so "the sanctioned function did
it" stops being checkable. Nothing legitimate is lost — at the revision that
introduced this rule, zero call sites across all four roots unpacked into the
submission constructor or into ``dataclasses.replace``.

What this scanner does NOT prove, stated plainly so nobody mistakes a green run
for more than it is: the sanctioned keyword's VALUE may be any expression,
including a call into a helper defined elsewhere. The real setter is such an
expression today. So the guarantee is "exactly one visible place assigns this
field, through a channel that names it", not "the decision itself cannot move".
A source scanner cannot deliver the second one; a reviewer reading the single
sanctioned line has to follow the expression from there.

KNOWN GAPS, NAMED DELIBERATELY. Each one needs the scanner to resolve something
an AST cannot: a binding, or a type. That is where a source gate stops being
able to answer.

Needing a BINDING followed:

    d = vars(sub)                          # the alias
    d["system_protective_close"] = True    # the write, on an ast.Name target

    setter = setattr                       # the alias
    setter(sub, "system_protective_close", True)

    Submission = TradeCommandSubmission    # the alias
    Submission(..., True)                  # positional, on an unrecognised name

    PlanExecutorService._emit_trade_command = _impostor   # rebinding the method

Needing a TYPE inferred:

    setattr(sub, "system_" + "protective_close", True)    # real setattr, hidden name

The last one is not an alias — the callable is the genuine builtin and the whole
expression is local. It is listed because refusing it is what costs: a census of
these four roots found 17 setattr forms naming a constant and 12 naming a
computed value, among them ``setattr(new_row, key, value)`` in the repository
and four in the backtest strategy. A blanket ban on the dynamic form would
report twelve correct call sites, which is the same mistake this gate already
made once against an ordinary dictionary and had to withdraw. Catching it
without them would mean knowing that ``sub`` IS a ``TradeCommandSubmission``,
which no AST walk can tell you.

Listing them is the point. A gate whose limits are unwritten reads as complete,
and the next person to extend it spends their effort on shapes already covered
instead of on the boundary. What actually carries the guarantee past this
boundary is not this file: it is the runtime truth table in
``tests/application/trade/test_caps_wiring_coverage.py``, which asserts the
VALUE the field takes for create/cancel/submit/replace and is indifferent to
every alias above. This scanner is defence in depth. If that truth table is
ever narrowed, this file stops being a second line and becomes the only one,
and it is not strong enough to be that.
"""

import ast
from pathlib import Path
from typing import Final

FIRST_PARTY_ROOTS: Final[tuple[str, ...]] = (
    "src/snapper",
    "proprietary/src",
    "integrations/snapper-delegate/src/snapper_delegate",
    "scripts",
)
FIELD: Final[str] = "system_protective_close"
SUBMISSION_MODULE: Final[str] = "src/snapper/application/trade/submission.py"
SUBMISSION_CLASS: Final[str] = "TradeCommandSubmission"
SANCTIONED_MODULE: Final[str] = "src/snapper/application/plans/service.py"
SANCTIONED_CLASS: Final[str] = "PlanExecutorService"
SANCTIONED_FUNCTION: Final[str] = "_emit_trade_command"
SANCTIONED_SCOPE: Final[str] = f"{SANCTIONED_CLASS}.{SANCTIONED_FUNCTION}"
REPLACE_FUNCTIONS: Final[frozenset[str]] = frozenset({"replace"})
SETATTR_FUNCTIONS: Final[frozenset[str]] = frozenset({"setattr", "__setattr__"})

AssignLike = ast.Assign | ast.AnnAssign | ast.AugAssign
Violation = tuple[str, int, str]
Setter = tuple[str, int, str, str, bool]


def _python_files() -> list[Path]:
    """Every first-party Python source file in scope.

    Roots that do not exist in this checkout are skipped rather than
    treated as empty, so a working tree without the proprietary submodule
    scans what it has instead of failing.

    Returns:
        Sorted paths, so the report is stable between runs.
    """
    files: list[Path] = []
    for root in FIRST_PARTY_ROOTS:
        base = Path(root)
        if not base.is_dir():
            continue
        files.extend(
            path
            for path in base.rglob("*.py")
            if "__pycache__" not in path.parts and "migrations" not in path.parts
        )
    return sorted(set(files))


def _parents(tree: ast.Module) -> dict[ast.AST, ast.AST]:
    """Map every node to its parent.

    Args:
        tree: Parsed module.

    Returns:
        Child-to-parent mapping covering the whole tree.
    """
    links: dict[ast.AST, ast.AST] = {}
    for node in ast.walk(tree):
        for child in ast.iter_child_nodes(node):
            links[child] = node
    return links


def _scope(links: dict[ast.AST, ast.AST], node: ast.AST) -> str:
    """Name the qualified class/function path enclosing a node.

    A bare function name is a LABEL: two different definitions can carry
    it, which is exactly how an impostor passed. The dotted path from the
    module down to the innermost definition is the closest thing to an
    identity the AST offers without resolving imports.

    Args:
        links: Child-to-parent mapping from :func:`_parents`.
        node: Node to locate.

    Returns:
        Dotted scope path, or ``"<module>"`` at module level.
    """
    chain: list[str] = []
    current: ast.AST | None = links.get(node)
    while current is not None:
        if isinstance(current, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            chain.append(current.name)
        current = links.get(current)
    return ".".join(reversed(chain)) if chain else "<module>"


def _field_position() -> int:
    """Read the field's positional index from the dataclass definition.

    Returns:
        Zero-based index of ``FIELD`` among the dataclass fields, or ``-1``
        when the class or the field cannot be found.
    """
    path = Path(SUBMISSION_MODULE)
    if not path.is_file():
        return -1
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or node.name != SUBMISSION_CLASS:
            continue
        index = 0
        for statement in node.body:
            if not isinstance(statement, ast.AnnAssign):
                continue
            if not isinstance(statement.target, ast.Name):
                continue
            if statement.target.id == FIELD:
                return index
            index += 1
    return -1


def _is_submission_call(node: ast.Call) -> bool:
    """Say whether a call constructs the submission dataclass.

    Args:
        node: Call node.

    Returns:
        True when the callee names ``TradeCommandSubmission``.
    """
    func = node.func
    if isinstance(func, ast.Name):
        return func.id == SUBMISSION_CLASS
    return isinstance(func, ast.Attribute) and func.attr == SUBMISSION_CLASS


def _is_replace_call(node: ast.Call) -> bool:
    """Say whether a call rebuilds a dataclass through ``replace``.

    Args:
        node: Call node.

    Returns:
        True when the callee is ``replace`` or ``dataclasses.replace``.
    """
    func = node.func
    if isinstance(func, ast.Name):
        return func.id in REPLACE_FUNCTIONS
    return isinstance(func, ast.Attribute) and func.attr in REPLACE_FUNCTIONS


def _is_setattr_call(node: ast.Call) -> bool:
    """Say whether a call sets the field by name through setattr.

    ``object.__setattr__`` is the documented way past ``frozen=True`` and
    carries the field as a plain string, so it is invisible to every
    keyword- and assignment-shaped check.

    Args:
        node: Call node.

    Returns:
        True when the callee is a setattr form naming ``FIELD``.
    """
    func = node.func
    named = isinstance(func, ast.Name) and func.id in SETATTR_FUNCTIONS
    attributed = isinstance(func, ast.Attribute) and func.attr in SETATTR_FUNCTIONS
    if not (named or attributed):
        return False
    return any(
        isinstance(argument, ast.Constant) and argument.value == FIELD for argument in node.args
    )


def _call_setters(node: ast.Call, position: int) -> list[tuple[int, str, bool]]:
    """Report the ways one call can set the field.

    Args:
        node: Call node.
        position: Positional index of the field in the dataclass.

    Returns:
        ``(lineno, reason, opaque)`` for each way this call reaches the field.
        ``opaque`` marks a channel that hides the field NAME, which no scope
        may excuse.
    """
    found: list[tuple[int, str, bool]] = []
    submission = _is_submission_call(node)
    if submission and position >= 0 and len(node.args) > position:
        found.append(
            (node.lineno, f"{FIELD} supplied positionally (argument {position + 1})", False)
        )
    if (submission or _is_replace_call(node)) and any(
        keyword.arg is None for keyword in node.keywords
    ):
        found.append((node.lineno, f"** unpacking may carry {FIELD}", True))
    if _is_setattr_call(node):
        found.append((node.lineno, f"{FIELD} set through a setattr form", False))
    if _is_namespace_update(node):
        found.append((node.lineno, "an object namespace is bulk-updated", True))
    return found


def _is_namespace(value: ast.expr) -> bool:
    """Say whether the expression evaluates to an object's attribute namespace.

    Args:
        value: The expression being subscripted.

    Returns:
        True for ``vars(x)``, ``x.__dict__`` and ``getattr(x, "__dict__")``.

    These are the spellings that reach a frozen dataclass's storage directly,
    without going through ``__setattr__`` and therefore without the
    ``FrozenInstanceError`` that makes an ordinary assignment impossible. The
    ``getattr`` form is included because it names the attribute in a constant a
    reader can see — unlike a binding, it needs no alias tracking to resolve.
    """
    if isinstance(value, ast.Call) and isinstance(value.func, ast.Name):
        if value.func.id == "vars":
            return True
        return value.func.id == "getattr" and any(
            isinstance(argument, ast.Constant) and argument.value == "__dict__"
            for argument in value.args
        )
    return isinstance(value, ast.Attribute) and value.attr == "__dict__"


def _subscript_setters(node: AssignLike, target: ast.Subscript) -> list[tuple[int, str, bool]]:
    """Report the ways one subscript target can reach the field.

    Args:
        node: The assignment statement, for its line number.
        target: The subscript being assigned to.

    Returns:
        ``(lineno, reason, opaque)`` for each way this target reaches the field.

    Both cases are reported as opaque, meaning no scope excuses them. A write
    through a namespace is a bypass of the frozen dataclass whether or not it
    happens in the sanctioned method: the sanctioned channel is the constructor
    keyword, and a reviewer reading that one line would not see this. A
    computed key on a namespace hides the field name outright. Measured across
    all four first-party roots before this was added: zero legitimate uses of
    either shape, so the ban costs nothing that exists.

    Only namespace targets are read. An earlier revision flagged the field's
    name as a key in ANY container, which a reviewer correctly called a false
    positive: ``payload["system_protective_close"] = False`` writes a
    dictionary, not the dataclass. The real hazard in that shape is the moment
    the dictionary reaches the constructor, and ``**`` unpacking into the
    submission type or into ``replace`` is already an unconditional violation,
    so nothing is lost by declining to guess about plain mappings.
    """
    if not _is_namespace(target.value):
        return []
    key = target.slice
    if isinstance(key, ast.Constant) and key.value != FIELD:
        return []
    named = isinstance(key, ast.Constant)
    reason = (
        f"{FIELD} written into an object namespace"
        if named
        else ("an object namespace is written with a computed key")
    )
    return [(node.lineno, reason, True)]


def _is_namespace_update(node: ast.Call) -> bool:
    """Say whether the call bulk-writes an object's attribute namespace.

    Args:
        node: Call node.

    Returns:
        True for ``vars(x).update(...)`` and ``x.__dict__.update(...)``.

    ``update`` reaches the same storage as a subscript and carries a mapping
    the gate cannot read, so it is the ``**``-unpacking hazard aimed straight
    at the instance dictionary. Closing the subscript spelling alone would
    have closed a synonym.
    """
    func = node.func
    return isinstance(func, ast.Attribute) and func.attr == "update" and _is_namespace(func.value)


def _target_setters(node: AssignLike, target: ast.expr) -> list[tuple[int, str, bool]]:
    """Report the ways one assignment target names the field.

    Args:
        node: The assignment statement, for its line number.
        target: One target of that statement.

    Returns:
        ``(lineno, reason, opaque)`` for each way this target reaches the field.
    """
    if isinstance(target, ast.Attribute) and target.attr == FIELD:
        return [(node.lineno, f"{FIELD} assigned", False)]
    if isinstance(target, ast.Subscript):
        return _subscript_setters(node, target)
    if _is_namespace(target):
        return [(node.lineno, "an object namespace is assigned wholesale", True)]
    return []


def _assign_targets(node: AssignLike) -> list[ast.expr]:
    """List the targets of one assignment-shaped statement.

    Args:
        node: The assignment statement.

    Returns:
        Every target expression the statement writes to.

    ``AnnAssign`` and ``AugAssign`` are handled alongside ``Assign`` because
    both name the field just as plainly, and a gate that reads only one of the
    three invites the other two.
    """
    if isinstance(node, ast.Assign):
        return list(node.targets)
    return [node.target]


def _assignments(tree: ast.Module, position: int) -> list[tuple[int, str, str, bool]]:
    """Find every place the field is given a value.

    Args:
        tree: Parsed module.
        position: Positional index of the field in the dataclass.

    Returns:
        ``(lineno, scope, reason, opaque)`` per setter.
    """
    links = _parents(tree)
    found: list[tuple[int, str, str, bool]] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.keyword) and node.arg == FIELD:
            line = node.value.lineno
            found.append((line, _scope(links, node), f"{FIELD} set by keyword", False))
        if isinstance(node, ast.Assign | ast.AnnAssign | ast.AugAssign):
            for target in _assign_targets(node):
                for line, reason, opaque in _target_setters(node, target):
                    found.append((line, _scope(links, node), reason, opaque))
        if isinstance(node, ast.Call):
            for line, reason, opaque in _call_setters(node, position):
                found.append((line, _scope(links, node), reason, opaque))
    return found


def _sanctioned_definition_exists() -> bool:
    """Say whether the sanctioned setter is a method of the sanctioned class.

    Pinning the definition is what stops a nested function from borrowing
    the qualified path of the method it hides inside.

    Returns:
        True when ``SANCTIONED_CLASS`` directly defines
        ``SANCTIONED_FUNCTION``.
    """
    path = Path(SANCTIONED_MODULE)
    if not path.is_file():
        return False
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    for node in ast.walk(tree):
        if not isinstance(node, ast.ClassDef) or node.name != SANCTIONED_CLASS:
            continue
        for statement in node.body:
            if isinstance(statement, ast.FunctionDef | ast.AsyncFunctionDef):
                if statement.name == SANCTIONED_FUNCTION:
                    return True
    return False


def _collect(position: int) -> list[Setter]:
    """Gather every setter across the first-party roots.

    Args:
        position: Positional index of the field in the dataclass.

    Returns:
        ``(path, lineno, scope, reason, opaque)`` per setter, in scan order.

    Every file is parsed. An earlier revision skipped any source mentioning
    neither the field nor the dataclass, which is a sound filter for every
    channel that spells the field out and a useless one for the channel that
    exists to avoid spelling it — a computed key into an object namespace
    names nothing, so the file it lives in would have been dropped before the
    AST was ever built. Measured cost of removing the filter: 0.95s to parse
    all 537 first-party files, against 0.01s to grep them. A gate whose reach
    depends on the bypass announcing itself is not a gate.
    """
    setters: list[Setter] = []
    for path in _python_files():
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
        for lineno, scope, reason, opaque in _assignments(tree, position):
            setters.append((path.as_posix(), lineno, scope, reason, opaque))
    return setters


def _report(violations: list[Violation]) -> int:
    """Print the failure report.

    Args:
        violations: Problems found.

    Returns:
        Always ``1``; the caller returns it as the exit status.
    """
    print(f"check-protective-close-provenance: {len(violations)} problem(s)")
    for where, lineno, what in sorted(violations):
        location = f"{where}:{lineno}" if where else "(project)"
        print(f"  {location}: {what}")
    print(f"  {FIELD} may only be set by {SANCTIONED_MODULE}")
    print(f"  {SANCTIONED_SCOPE}(), which no caller-facing transport reaches.")
    print("  A caller's own reduce_only is an assertion of intent, not proof of")
    print("  reduction; the executor already refuses to trust it without")
    print("  authoritative position truth, and this admission would undo that.")
    return 1


def main() -> int:
    """Require exactly one sanctioned setter for the protective-close provenance.

    Returns:
        ``0`` when clean, ``1`` when a violation was found.
    """
    position = _field_position()
    violations: list[Violation] = []
    if position < 0:
        violations.append(("", 0, f"cannot locate {SUBMISSION_CLASS}.{FIELD} to scan for it"))
    if not _sanctioned_definition_exists():
        violations.append(("", 0, f"{SANCTIONED_SCOPE} is not defined where it is sanctioned"))

    setters = _collect(position)
    for where, lineno, scope, reason, opaque in setters:
        sanctioned = where == SANCTIONED_MODULE and scope == SANCTIONED_SCOPE
        if opaque or not sanctioned:
            violations.append((where, lineno, f"{reason} in {scope}()"))
    if len(setters) != 1:
        violations.append(("", 0, f"expected exactly one setter of {FIELD}, found {len(setters)}"))

    if not violations:
        return 0
    return _report(violations)


if __name__ == "__main__":
    raise SystemExit(main())
