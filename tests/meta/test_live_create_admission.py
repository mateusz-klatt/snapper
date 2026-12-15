"""Meta-audit: every writer of a trade command row passes the central live admission.

A live CREATE reaches the venue only from a committed ``trade_commands`` row:
the outbox polls that table and ``notify()`` only wakes the poller. So the
order-resolution guard holds for every live order exactly when every function
that writes a new ``TradeCommand`` row calls ``admit_live_create`` in the same
transaction before it stages the row. This audit discovers those functions
statically, in the style of ``scripts/check_delegate_boundary.py``:

- every ``TradeCommand(...)`` construction and every Core ``insert(TradeCommand)``
  under ``src/snapper`` and ``proprietary/src`` must be preceded, inside the same
  function, by a call to ``admit_live_create``;
- the only exemptions are the pinned lifecycle writers, which add SCD2 successor
  revisions of a command that was admitted when it was created;
- the one-shot round-trip package never sends, notifies or publishes, so a
  one-shot order cannot reach the bus outside its journal transaction.

Adding a writer without the admission call, or a send to the one-shot package,
fails this audit.
"""

import ast
from pathlib import Path
from typing import Final

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
SCAN_ROOTS: Final = (REPO_ROOT / "src" / "snapper", REPO_ROOT / "proprietary" / "src")
ONESHOT_PACKAGE: Final = REPO_ROOT / "src" / "snapper" / "application" / "oneshot_roundtrip"
ADMISSION: Final = "admit_live_create"
WRITER_MODEL: Final = "TradeCommand"
_CORE_INSERTS: Final = frozenset({"insert", "sa_insert", "pg_insert", "sqlite_insert"})
_ONESHOT_FORBIDDEN: Final = frozenset({"send", "send_multipart", "notify", "publish"})
_ONESHOT_FORBIDDEN_WRITERS: Final = frozenset({"insert_trade_command"})

REVISION_WRITERS: Final[frozenset[tuple[str, str]]] = frozenset(
    {
        ("src/snapper/data/repository.py", "update_trade_command_status"),
        ("src/snapper/data/repository.py", "advance_trade_command_lifecycle"),
        ("src/snapper/data/repository.py", "bulk_dispatch_trade_commands"),
    }
)
"""Writers that only add an SCD2 successor revision of an existing command.

Their successor keeps the admitted command's identity and material; a new
entry here needs a review that the function cannot create a new command.
"""

FunctionNode = ast.FunctionDef | ast.AsyncFunctionDef


def _call_name(call: ast.Call) -> str | None:
    """Return the called name for ``name(...)`` and ``obj.name(...)`` calls."""
    func = call.func
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _is_command_write(call: ast.Call) -> bool:
    """Return whether a call constructs or Core-inserts a ``TradeCommand`` row."""
    name = _call_name(call)
    if name == WRITER_MODEL:
        return True
    if name not in _CORE_INSERTS or not call.args:
        return False
    target = call.args[0]
    return isinstance(target, ast.Name) and target.id == WRITER_MODEL


def _own_calls(function: FunctionNode) -> list[ast.Call]:
    """Return the calls in a function body, excluding nested function bodies."""
    calls: list[ast.Call] = []
    pending: list[ast.AST] = list(function.body)
    while pending:
        node = pending.pop()
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.Lambda)):
            continue
        if isinstance(node, ast.Call):
            calls.append(node)
        pending.extend(ast.iter_child_nodes(node))
    return calls


def _functions(tree: ast.Module) -> list[FunctionNode]:
    """Return every function definition in a module, nested ones included."""
    return [
        node for node in ast.walk(tree) if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef))
    ]


def admission_violations(path: Path, rel: str) -> list[str]:
    """Report each command write in a file that does not follow central admission.

    Args:
        path: Python source file.
        rel: Repository-relative spelling used in the report and the allowlist.

    Returns:
        ``rel:line:function`` for each unadmitted command write.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    violations: list[str] = []
    for function in _functions(tree):
        if (rel, function.name) in REVISION_WRITERS:
            continue
        calls = _own_calls(function)
        admitted = [call.lineno for call in calls if _call_name(call) == ADMISSION]
        for call in calls:
            if _is_command_write(call) and not any(line < call.lineno for line in admitted):
                violations.append(f"{rel}:{call.lineno}:{function.name}")
    return violations


def oneshot_send_violations(path: Path, rel: str) -> list[str]:
    """Report each send, notify, publish or command insert in a one-shot module.

    Args:
        path: Python source file of the one-shot package.
        rel: Repository-relative spelling used in the report.

    Returns:
        ``rel:line:name`` for each forbidden call.
    """
    tree = ast.parse(path.read_text(encoding="utf-8"), filename=str(path))
    forbidden = _ONESHOT_FORBIDDEN | _ONESHOT_FORBIDDEN_WRITERS
    calls = [node for node in ast.walk(tree) if isinstance(node, ast.Call)]
    return [
        f"{rel}:{call.lineno}:{_call_name(call)}"
        for call in sorted(calls, key=lambda call: (call.lineno, call.col_offset))
        if _call_name(call) in forbidden
    ]


def _sources(root: Path) -> list[Path]:
    """Return the Python sources under a root, empty when the root is absent."""
    return sorted(root.rglob("*.py")) if root.is_dir() else []


def _rel(path: Path) -> str:
    """Return a path relative to the repository root, in POSIX spelling."""
    return path.relative_to(REPO_ROOT).as_posix()


def test_every_command_writer_calls_central_admission() -> None:
    """Every function that writes a TradeCommand row admits it first.

    Given: The backend sources under ``src/snapper`` and ``proprietary/src``.
    When: Each ``TradeCommand`` construction and Core insert is located.
    Then: Each is preceded by ``admit_live_create`` in its function, or the
        function is a pinned lifecycle revision writer.
    """
    violations = [
        violation
        for root in SCAN_ROOTS
        for path in _sources(root)
        for violation in admission_violations(path, _rel(path))
    ]

    assert violations == []


def test_revision_writer_allowlist_is_not_stale() -> None:
    """Every pinned revision writer still exists and still writes a command row.

    Given: The pinned lifecycle revision writers.
    When: Their defining files are parsed.
    Then: Each named function exists and contains a ``TradeCommand`` write,
        so an exemption cannot outlive the code it covers.
    """
    found: set[tuple[str, str]] = set()
    for rel, name in REVISION_WRITERS:
        tree = ast.parse((REPO_ROOT / rel).read_text(encoding="utf-8"))
        for function in _functions(tree):
            if function.name == name and any(map(_is_command_write, _own_calls(function))):
                found.add((rel, name))

    assert found == REVISION_WRITERS


def test_central_writers_are_discovered() -> None:
    """The audit sees the known live CREATE writers, so a broken scan cannot pass.

    Given: The repository, and the one-shot journal.
    When: Their command writes are located.
    Then: The repository's three creating writers and the one-shot journal
        writer are each found, preceded by the admission call.
    """
    expected = {
        ("src/snapper/data/repository.py", "insert_trade_command"),
        ("src/snapper/data/repository.py", "insert_paired_compensation_command"),
        ("src/snapper/data/repository.py", "claim_leg_and_insert_flatten_command"),
        ("src/snapper/application/oneshot_roundtrip/workflow.py", "_insert_admitted_command"),
    }
    seen: set[tuple[str, str]] = set()
    for rel in {rel for rel, _ in expected}:
        tree = ast.parse((REPO_ROOT / rel).read_text(encoding="utf-8"))
        for function in _functions(tree):
            calls = _own_calls(function)
            if any(map(_is_command_write, calls)) and any(
                _call_name(call) == ADMISSION for call in calls
            ):
                seen.add((rel, function.name))

    assert expected <= seen


def test_oneshot_package_never_sends_outside_its_journal() -> None:
    """The one-shot package reaches the bus only through its committed command row.

    Given: Every module of the one-shot round-trip package.
    When: Their calls are scanned.
    Then: None sends, notifies, publishes or inserts a command through the
        repository; the engine notifies only after the journal commit.
    """
    violations = [
        violation
        for path in _sources(ONESHOT_PACKAGE)
        for violation in oneshot_send_violations(path, _rel(path))
    ]

    assert violations == []


def test_synthetic_bypass_is_reported(tmp_path: Path) -> None:
    """A writer that skips admission, or admits after the write, is reported.

    Given: A module with one unadmitted writer, one admitted after the write,
        one Core insert, one correctly admitted writer and a nested helper.
    When: The admission audit scans it.
    Then: The three bypasses are reported and the admitted writer is not.
    """
    source = tmp_path / "bypass.py"
    source.write_text(
        "async def bypass(session, row):\n"
        "    session.add(TradeCommand(**row))\n"
        "\n"
        "async def late(session, row):\n"
        "    session.add(models.TradeCommand(**row))\n"
        "    await admit_live_create(session, row)\n"
        "\n"
        "async def core(session, row):\n"
        "    await session.execute(insert(TradeCommand).values(**row))\n"
        "\n"
        "async def admitted(session, row):\n"
        "    await admit_live_create(session, row)\n"
        "    def nested():\n"
        "        return TradeCommand(**row)\n"
        "    session.add(TradeCommand(**row))\n"
        "    session.execute(insert(Other))\n"
        "    session.execute(insert())\n"
        "    (lambda: None)()\n",
        encoding="utf-8",
    )

    violations = admission_violations(source, "bypass.py")

    assert sorted(violations) == sorted(
        ["bypass.py:2:bypass", "bypass.py:5:late", "bypass.py:9:core", "bypass.py:14:nested"]
    )


def test_synthetic_oneshot_send_is_reported(tmp_path: Path) -> None:
    """A one-shot module that notifies or inserts outside the journal is reported.

    Given: A module that notifies the outbox and calls ``insert_trade_command``.
    When: The one-shot send audit scans it.
    Then: Both calls are reported.
    """
    source = tmp_path / "oneshot.py"
    source.write_text(
        "async def run(outbox, repository, row):\n"
        "    await repository.insert_trade_command(row)\n"
        "    outbox.notify()\n"
        "    log(row)\n",
        encoding="utf-8",
    )

    violations = oneshot_send_violations(source, "oneshot.py")

    assert violations == ["oneshot.py:2:insert_trade_command", "oneshot.py:3:notify"]


def test_sources_of_missing_root_are_empty(tmp_path: Path) -> None:
    """An absent optional root, such as a missing submodule, scans nothing.

    Given: A path that does not exist.
    When: Its sources are listed.
    Then: The list is empty.
    """
    assert _sources(tmp_path / "absent") == []
