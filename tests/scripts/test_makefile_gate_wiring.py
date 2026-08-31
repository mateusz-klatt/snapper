"""Every policy gate the Makefile defines must actually run in the quality gate.

A gate that is written, given a target and listed in ``.PHONY`` but never
reached from ``check-all`` is worse than no gate at all: the branch that adds it
reads as protected, the script passes when anyone runs it by hand, and nothing
ever runs it in anger. That happened to ``check-protective-close-provenance``,
which shipped with a target, a ``.PHONY`` entry and a docstring promising it
"fails the build" while having no edge to the aggregate at all.

The check is transitive on purpose. ``check-complexity-ratchet`` is reached
through ``lint``, not through the ``check`` prerequisite list, so a scanner that
reads one line reports it as orphaned. That false positive is the reason this
resolves the whole prerequisite graph instead.
"""

import re
from pathlib import Path

_MAKEFILE = Path(__file__).resolve().parents[2] / "Makefile"
_RULE = re.compile(r"^([A-Za-z0-9_][A-Za-z0-9_.-]*)\s*:(?!=)\s*(.*)$")
_AGGREGATE = "check-all"


def _prerequisites() -> dict[str, list[str]]:
    """Parse the Makefile into a target-to-prerequisites map.

    Returns:
        Every explicit rule's prerequisites, keyed by target name. Recipe lines
        (tab-indented) and variable assignments are skipped, and ``.PHONY`` is
        excluded because it lists every target and would make the graph
        trivially complete.
    """
    graph: dict[str, list[str]] = {}
    for line in _MAKEFILE.read_text(encoding="utf-8").splitlines():
        if not line or line.startswith(("\t", " ", "#")):
            continue
        match = _RULE.match(line)
        if match is None:
            continue
        target, prereqs = match.group(1), match.group(2)
        if target.startswith("."):
            continue
        graph.setdefault(target, []).extend(prereqs.split())
    return graph


def _reachable_from(graph: dict[str, list[str]], root: str) -> set[str]:
    """Collect every target reachable from ``root`` through prerequisites.

    Args:
        graph: Target-to-prerequisites map.
        root: The aggregate target to start from.

    Returns:
        Every transitively required target, including ``root`` itself.
    """
    seen: set[str] = set()
    pending = [root]
    while pending:
        target = pending.pop()
        if target in seen:
            continue
        seen.add(target)
        pending.extend(graph.get(target, []))
    return seen


def test_every_check_target_is_reached_by_the_quality_gate() -> None:
    """A gate nobody runs protects nothing.

    Given: every ``check-*`` target the Makefile defines,
    When: the prerequisite graph is resolved transitively from ``check-all``,
    Then: each one is reached.

    This is the assertion that would have caught a shipped-but-unwired gate the
    moment its target was added, rather than during an unrelated conflict
    investigation days later.
    """
    graph = _prerequisites()
    reachable = _reachable_from(graph, _AGGREGATE)
    defined = {target for target in graph if target.startswith("check-")}
    orphaned = sorted(defined - reachable - {_AGGREGATE})

    assert orphaned == []


def test_the_aggregate_itself_is_defined() -> None:
    """The guard above is vacuous if the aggregate target disappears.

    Given: the parsed Makefile,
    When: the aggregate target is looked up,
    Then: it exists and has prerequisites.

    Without this, renaming ``check-all`` would leave the reachability test
    passing against an empty set and silently stop protecting anything.
    """
    graph = _prerequisites()

    assert graph.get(_AGGREGATE)
