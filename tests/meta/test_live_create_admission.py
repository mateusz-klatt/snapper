"""Audit statically visible command writes for central live admission.

The outbox polls committed ``trade_commands`` rows. Each new order must pass
``admit_live_create`` in the same transaction before the writer stages its row.
This audit checks common Python write paths under ``src/snapper`` and
``proprietary/src``.

- ORM construction, Core inserts and passing the model to an unknown factory
  require an earlier awaited ``admit_live_create`` in the same scope. The audit
  follows imported and directly assigned names and treats lambdas separately.
- Literal SQL inserts into ``trade_commands`` are forbidden, including those
  prepared outside the function that executes them.
- Each pinned lifecycle writer may construct one SCD2 successor using the
  existing command's material.
- One-shot modules must keep sending, notifying and publishing outside the
  journal writer.

This is a source-order check over backend Python. It cannot prove control flow,
transaction identity or row equality. Reflection, names passed through containers
or returned by other modules, dynamically assembled SQL and external scripts
need separate review. The runtime dispatch guard still checks the committed row.
"""

import ast
import re
from collections.abc import Iterator
from pathlib import Path
from typing import Final

REPO_ROOT: Final = Path(__file__).resolve().parents[2]
SCAN_ROOTS: Final = (REPO_ROOT / "src" / "snapper", REPO_ROOT / "proprietary" / "src")
ONESHOT_PACKAGE: Final = REPO_ROOT / "src" / "snapper" / "application" / "oneshot_roundtrip"
ADMISSION: Final = "admit_live_create"
WRITER_MODEL: Final = "TradeCommand"
_MODEL_NAMES: Final = frozenset({WRITER_MODEL})
_NON_CREATORS: Final = frozenset(
    {
        "_spot_owned_command_scope",
        "aliased",
        "correlate",
        "join",
        "outerjoin",
        "select",
        "select_from",
        "update",
        "where_active",
        "where_open_version",
    }
)
_SQL_INSERT: Final = re.compile(
    r"\b(?:insert(?:\s+or\s+\w+)?|replace)\s+into\s+"
    r'(?:(?:\w+|"[^"]+"|\[\w+\]|`\w+`)\s*\.\s*)?'
    r'["\[`]?trade_commands\b',
    re.IGNORECASE,
)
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
_PROTECTIVE_REVISIONS: Final = {
    ("src/snapper/data/protective_plan_recovery.py", "_write_expired_protective_refusal"),
    ("src/snapper/data/repository.py", "_retire_cancelled_protective_replacement"),
}
_HALT_CANCEL: Final = ("src/snapper/application/trade/live_halt_sweep.py", "_command")
Scope = ast.Module | ast.ClassDef | FunctionNode | ast.Lambda


def _call_name(call: ast.Call) -> str | None:
    """Return the called name for ``name(...)`` and ``obj.name(...)`` calls."""
    func = call.func
    if isinstance(func, ast.Name):
        return func.id
    if isinstance(func, ast.Attribute):
        return func.attr
    return None


def _is_command_model(expr: ast.expr, aliases: frozenset[str]) -> bool:
    """Recognize the model, its SQLAlchemy table and explicit table constructors."""
    if isinstance(expr, ast.Name):
        return expr.id in aliases
    if isinstance(expr, ast.Attribute):
        return expr.attr == WRITER_MODEL or (
            expr.attr in {"__table__", "insert"} and _is_command_model(expr.value, aliases)
        )
    if isinstance(expr, ast.Subscript) and isinstance(expr.slice, ast.Constant):
        return expr.slice.value == "trade_commands"
    if isinstance(expr, ast.Call) and _call_name(expr) in {"Table", "table"} and expr.args:
        name = expr.args[0]
        return isinstance(name, ast.Constant) and name.value == "trade_commands"
    return False


def _model_aliases(nodes: list[ast.AST], inherited: frozenset[str]) -> frozenset[str]:
    """Collect import aliases and simple assignments local to this lexical scope."""
    aliases = inherited.union(
        node.asname
        for node in nodes
        if isinstance(node, ast.alias) and node.name == WRITER_MODEL and node.asname
    )
    for node in nodes:
        if isinstance(node, (ast.Assign, ast.AnnAssign)) and node.value is not None:
            if _is_command_model(node.value, aliases):
                targets = node.targets if isinstance(node, ast.Assign) else [node.target]
                aliases = aliases.union(t.id for t in targets if isinstance(t, ast.Name))
    return aliases


def _is_command_write(call: ast.Call, aliases: frozenset[str] = _MODEL_NAMES) -> bool:
    """Treat unknown factories receiving the model as potential command writers."""
    if _is_command_model(call.func, aliases):
        return True
    name = _call_name(call)
    if name in _NON_CREATORS:
        return False
    arguments = [*call.args, *(kw.value for kw in call.keywords)]
    return any(_is_command_model(arg, aliases) for arg in arguments)


def _own_nodes(scope: Scope) -> Iterator[ast.AST]:
    """Visit statements in source order without borrowing admission from another scope."""
    pending: list[ast.AST] = (
        [scope.body] if isinstance(scope, ast.Lambda) else list(reversed(scope.body))
    )
    while pending:
        node = pending.pop()
        yield node
        if not isinstance(node, Scope):
            pending.extend(reversed(list(ast.iter_child_nodes(node))))


def _own_calls(function: FunctionNode) -> list[ast.Call]:
    """Return calls in the function body, excluding nested scopes."""
    return [node for node in _own_nodes(function) if isinstance(node, ast.Call)]


def _revision_constructor(nodes: list[ast.AST]) -> ast.Call | None:
    """Exempt only one direct constructor carrying forward the admitted material."""
    for node in nodes:
        if isinstance(node, ast.Call) and _call_name(node) == WRITER_MODEL:
            if any(
                kw.arg is None
                and isinstance(kw.value, ast.Call)
                and _call_name(kw.value) == "_trade_command_carry_kwargs"
                for kw in node.keywords
            ):
                return node
    return None


def _protective_revision(function: FunctionNode) -> ast.Call | None:
    """Recognize the adjacent carry, failure update and exact-id revision of a fired exit."""
    body = function.body
    for carry, update, write in zip(body, body[1:], body[2:], strict=False):
        if ast.unparse(carry) not in {
            "values = self._trade_command_carry_kwargs(command)",
            "values = repository._trade_command_carry_kwargs(command)",
        }:
            continue
        if not isinstance(update, ast.Expr) or not isinstance(update.value, ast.Call):
            continue
        change = update.value
        if ast.unparse(change.func) != "values.update" or change.args:
            continue
        terms = {item.arg: ast.unparse(item.value) for item in change.keywords}
        if (
            set(terms)
            != {
                "status",
                "last_error",
                "attempt_count",
                "dispatched_at",
                "terminal_at",
                "session_id",
                "sequence_id",
            }
            or terms["status"] != "TradeCommandStatusEnum.FAILED"
        ):
            continue
        if not isinstance(write, ast.Expr) or not isinstance(write.value, ast.Await):
            continue
        call = write.value.value
        if isinstance(call, ast.Call) and ast.unparse(call) in {
            "close_and_insert_existing(session, TradeCommand, [TradeCommand.id == command.id], values, now)",
            "close_and_insert_existing(session, TradeCommand, [TradeCommand.id == command.id], values, plan.timestamp)",
        }:
            return call
    return None


def _non_create(scope: Scope, key: tuple[str, str], nodes: list[ast.AST]) -> ast.Call | None:
    """Pin one lifecycle successor or one literal system cancel in its exact writer."""
    if key in REVISION_WRITERS:
        return _revision_constructor(nodes)
    if isinstance(scope, FunctionNode) and key in _PROTECTIVE_REVISIONS:
        return _protective_revision(scope)
    if key == _HALT_CANCEL:
        for node in nodes:
            if not isinstance(node, ast.Return) or not isinstance(node.value, ast.Call):
                continue
            call = node.value
            if _call_name(call) == WRITER_MODEL and any(
                item.arg == "command_type"
                and isinstance(item.value, ast.Constant)
                and item.value.value == "cancel"
                for item in call.keywords
            ):
                return call
    return None


def _scope_violations(scope: Scope, rel: str, inherited: frozenset[str]) -> Iterator[str]:
    """Check each scope independently and forbid raw SQL even after admission."""
    name = (
        scope.name
        if isinstance(scope, (FunctionNode, ast.ClassDef))
        else ("<lambda>" if isinstance(scope, ast.Lambda) else "<module>")
    )
    nodes = list(_own_nodes(scope))
    aliases = _model_aliases(nodes, inherited)
    revision = _non_create(scope, (rel, name), nodes)
    admitted = [
        node.lineno
        for node in nodes
        if isinstance(node, ast.Await)
        and isinstance(node.value, ast.Call)
        and _call_name(node.value) == ADMISSION
    ]
    for node in nodes:
        if isinstance(node, Scope):
            yield from _scope_violations(node, rel, aliases)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if _SQL_INSERT.search(node.value):
                yield f"{rel}:{node.lineno}:{name}"
        elif isinstance(node, ast.Call) and node is not revision:
            if _is_command_write(node, aliases) and not any(
                line < node.lineno for line in admitted
            ):
                yield f"{rel}:{node.lineno}:{name}"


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
    source = path.read_text(encoding="utf-8")
    if WRITER_MODEL not in source and "trade_commands" not in source.lower():
        return []
    tree = ast.parse(source, filename=str(path))
    return list(_scope_violations(tree, rel, _MODEL_NAMES))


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
    pinned = REVISION_WRITERS | _PROTECTIVE_REVISIONS | {_HALT_CANCEL}
    for rel, name in pinned:
        tree = ast.parse((REPO_ROOT / rel).read_text(encoding="utf-8"))
        for function in _functions(tree):
            if (
                function.name == name
                and _non_create(function, (rel, name), list(_own_nodes(function))) is not None
            ):
                found.add((rel, name))

    assert found == pinned


def test_central_writers_are_discovered() -> None:
    """The audit sees the known live CREATE writers, so a broken scan cannot pass.

    Given: The repository, and the one-shot journal.
    When: Their command writes are located.
    Then: The repository, one-shot journal and protective replacement
        writers are each found, preceded by the admission call.
    """
    expected = {
        ("src/snapper/data/repository.py", "insert_trade_command"),
        ("src/snapper/data/repository.py", "insert_paired_compensation_command"),
        ("src/snapper/data/repository.py", "claim_leg_and_insert_flatten_command"),
        ("src/snapper/application/oneshot_roundtrip/workflow.py", "_insert_admitted_command"),
        ("src/snapper/data/protective_plan_recovery.py", "replace_refused_protective_child"),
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


def test_synthetic_aliases_and_factories_are_reported(tmp_path: Path) -> None:
    """Follow ordinary model aliases and reject unaudited constructor factories.

    Given: imported and assigned names, table expressions and a model passed to a factory.
    When: the audit scans the writer scopes, including module and lambda bodies.
    Then: each unadmitted creation is reported without flagging reads or unrelated models.
    """
    source = tmp_path / "factory.py"
    source.write_text(
        "from snapper.data.models import TradeCommand as Command\n"
        "from sqlalchemy import insert as put\n"
        "build = partial(Command, mode='live')\n"
        "factory = lambda row: Command(**row)\n"
        "async def writer(s, row):\n"
        "    model = models.TradeCommand\n"
        "    s.add(model(**row))\n"
        "    await s.execute(put(Command).values(**row))\n"
        "    await s.execute(sa.insert(models.TradeCommand.__table__))\n"
        "    await s.execute(Command.__table__.insert())\n"
        "    s.add(make(model=Command, values=row))\n"
        "    await s.bulk_insert_mappings(Command, [row])\n"
        "    await s.execute(sa.insert(sa.table('trade_commands')))\n"
        "    await s.execute(select(Command))\n"
        "    await s.execute(put(Other))\n"
        "    admit_live_create(s, row)\n"
        "    s.add(Command(**row))\n"
        "async def approved(s, row):\n"
        "    await admit_live_create(s, row)\n"
        "    s.add(Command(**row))\n"
        "    factory = lambda row: TradeCommand(**row)\n"
        "def unrelated(row):\n"
        "    model = Other\n"
        "    return model(**row)\n"
        "async def table_alias(s):\n"
        "    table = metadata.tables['trade_commands']\n"
        "    new = table.insert\n"
        "    await s.execute(new())\n",
        encoding="utf-8",
    )
    assert sorted(admission_violations(source, source.name)) == sorted(
        [
            "factory.py:3:<module>",
            "factory.py:4:<lambda>",
            "factory.py:21:<lambda>",
            "factory.py:28:table_alias",
            *(f"factory.py:{line}:writer" for line in (7, 8, 9, 10, 11, 12, 13, 17)),
        ]
    )


def test_literal_sql_command_inserts_are_reported(tmp_path: Path) -> None:
    """Reject direct command inserts even when the SQL lives outside the writer.

    Given: literal SQL, including quoted names, a schema and SQLite conflict syntax.
    When: the audit sees raw statements and SQLAlchemy text expressions.
    Then: it rejects direct inserts and ignores selects and similarly named tables.
    """
    source = tmp_path / "direct.py"
    source.write_text(
        "SQL = 'INSERT INTO trade_commands (id) VALUES (:id)'\n"
        "async def write(s, row):\n"
        '    await s.execute(text(\'insert \\n into "public"."trade_commands" values (1)\'))\n'
        "    s.exec_driver_sql('INSERT OR IGNORE INTO [trade_commands] VALUES (2)')\n"
        "    await admit_live_create(s, row)\n"
        "    await s.execute(text(f'INSERT INTO trade_commands VALUES ({row})'))\n"
        "    await s.execute(text('SELECT * FROM trade_commands'))\n"
        "    await s.execute(text('insert into trade_commands_archive values (1)'))\n",
        encoding="utf-8",
    )
    assert sorted(admission_violations(source, source.name)) == [
        "direct.py:1:<module>",
        "direct.py:3:write",
        "direct.py:4:write",
        "direct.py:6:write",
    ]


def test_revision_exception_only_covers_one_successor(tmp_path: Path) -> None:
    """An approved lifecycle writer cannot stage an additional unguarded order.

    Given: a lifecycle writer with one valid successor and two extra commands.
    When: the audit scans that exact file and method name.
    Then: only one constructor using the material from the existing order is exempt.
    """
    rel = "src/snapper/data/repository.py"
    source = tmp_path / "repository.py"
    source.write_text(
        "async def update_trade_command_status(self, existing, row):\n"
        "    TradeCommand(**row)\n"
        "    TradeCommand(**self._trade_command_carry_kwargs(existing))\n"
        "    TradeCommand(**self._trade_command_carry_kwargs(existing))\n",
        encoding="utf-8",
    )
    assert admission_violations(source, rel) == [
        f"{rel}:2:update_trade_command_status",
        f"{rel}:4:update_trade_command_status",
    ]


def test_protective_writers_cannot_insert_fresh_commands(tmp_path: Path) -> None:
    """Fail closed on a changed halt cancel or a replacement disguised as a revision.

    Given: The exact protective writer functions from the backend.
    When: A cancel becomes a submit or the failed revision changes the client id.
    Then: The audit flags each modified writer.
    """
    for rel, name in _PROTECTIVE_REVISIONS | {_HALT_CANCEL}:
        source = tmp_path / Path(rel).name
        original = (REPO_ROOT / rel).read_text(encoding="utf-8")
        if (rel, name) == _HALT_CANCEL:
            modified = original.replace('command_type="cancel"', 'command_type="submit"')
        else:
            modified = original.replace(
                "status=TradeCommandStatusEnum.FAILED,",
                "status=TradeCommandStatusEnum.FAILED, client_order_id='new',",
            )
        source.write_text(modified, encoding="utf-8")
        assert any(item.endswith(f":{name}") for item in admission_violations(source, rel))
