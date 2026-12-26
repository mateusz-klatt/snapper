"""Unit, repository-dialect, and writer-coverage tests for per-instrument candle locks."""

import ast
import re
import zlib
from collections.abc import AsyncIterator
from collections.abc import Iterator
from contextlib import asynccontextmanager
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC
from datetime import datetime
from pathlib import Path
from unittest.mock import AsyncMock
from unittest.mock import MagicMock

import pytest
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session as SyncSession

from snapper.data.candle_instrument_locks import CANDLE_INSTRUMENT_LOCK_BUDGET_MS
from snapper.data.candle_instrument_locks import CANDLE_INSTRUMENT_LOCK_NAMESPACE
from snapper.data.candle_instrument_locks import CANDLE_WIDE_LOCK_NAMESPACE
from snapper.data.candle_instrument_locks import CANDLE_WIDE_LOCK_THRESHOLD
from snapper.data.candle_instrument_locks import candle_instrument_lock_keys
from snapper.data.candle_instrument_locks import candle_instrument_lock_sql
from snapper.data.repository import DatabaseRepository
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository_types import CandleArchiveKey

_SRC_ROOT = Path(__file__).resolve().parents[2] / "src" / "snapper"
_RAW_CANDLE_WRITE_RE = re.compile(
    r"\b(?:insert\s+into|update|delete\s+from|truncate|copy)\s+(?:public\.)?candles\b",
    re.IGNORECASE,
)


@dataclass(frozen=True, slots=True)
class _CandleLockSpec:
    """Lock contract for one candle writer or fenced read."""

    owner: str
    method: str
    advisory_mode: str
    budgeted: bool
    table_mode: str
    fence_callee: str


_CANDLE_OPERATION_LOCK_SPECS: tuple[_CandleLockSpec, ...] = (
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "upsert_candles",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_prepare_live_candle_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "insert_missing_native_candles",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_repair_missing_candles",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "insert_missing_calculated_candles",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_repair_missing_candles",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "insert_missing_synthesized_candles",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_repair_missing_candles",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "insert_missing_candles",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_insert_missing_candles_in_session",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "correct_false_zero_candles",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_apply_false_zero_corrections",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "correct_false_zero_candles_from_ohlcv",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_apply_false_zero_corrections",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "rebuild_synthesized_candles",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_candle_reconciliation_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "upsert_historical_synthesized_candles",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_candle_reconciliation_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "commit_repaired_synthesized_candle",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_candle_reconciliation_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "void_candle_versions",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_candle_reconciliation_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "get_canonical_candle_public_id",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_canonical_candle_public_id_in_session",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "get_canonical_candle_public_ids",
        "shared",
        True,
        "ROW EXCLUSIVE",
        "_canonical_candle_public_ids_in_session",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "observe_candle_void",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_candle_reconciliation_write",
    ),
    _CandleLockSpec(
        "SQLAlchemyRepository",
        "supersede_current_candles",
        "shared",
        False,
        "ROW EXCLUSIVE",
        "candle_instrument_lock_sql",
    ),
    _CandleLockSpec(
        "DatabaseRepository",
        "delete_exported_closed_candles",
        "shared",
        False,
        "ROW EXCLUSIVE",
        "candle_instrument_lock_sql",
    ),
    _CandleLockSpec(
        "DatabaseRepository",
        "restore_candle_archive_batch",
        "exclusive",
        True,
        "ROW EXCLUSIVE",
        "_begin_sync_candle_fence",
    ),
)

_EXPECTED_PHYSICAL_WRITE_SITES: frozenset[tuple[str, str]] = frozenset(
    {
        ("data/repository.py", "DatabaseRepository.delete_exported_closed_candles"),
        ("data/repository.py", "DatabaseRepository.restore_candle_archive_batch"),
        ("data/repository.py", "SQLAlchemyRepository._close_candle_versions"),
        ("data/repository.py", "SQLAlchemyRepository._missing_candle_batch_insert_statement"),
        ("data/repository.py", "SQLAlchemyRepository._missing_candle_insert_statement"),
        ("data/repository.py", "SQLAlchemyRepository._prepare_live_candle_write"),
        ("data/repository.py", "SQLAlchemyRepository._replace_synthesized_candle_version"),
        ("data/repository.py", "SQLAlchemyRepository._upsert_candle_row"),
        ("data/repository.py", "SQLAlchemyRepository._upsert_unique_candle_rows"),
        ("data/repository.py", "SQLAlchemyRepository.supersede_current_candles"),
    }
)


def _target_is_candle(node: ast.AST) -> bool:
    """Return whether an AST expression refers to the ``Candle`` model or its table.

    Args:
        node: AST node passed as the first argument to a SQLAlchemy DML helper.

    Returns:
        ``True`` when the expression targets ``Candle`` or ``Candle.__table__``.
    """
    if isinstance(node, ast.Name):
        return node.id == "Candle"
    if isinstance(node, ast.Attribute) and node.attr == "__table__":
        return _target_is_candle(node.value)
    if (
        isinstance(node, ast.Call)
        and isinstance(node.func, ast.Name)
        and node.func.id == "cast"
        and len(node.args) == 2
    ):
        return _target_is_candle(node.args[1])
    return False


def _docstring_nodes(tree: ast.AST) -> set[int]:
    """Return object IDs of docstring string literal nodes in an AST.

    Args:
        tree: Parsed Python module AST.

    Returns:
        Set of ``id(node)`` values for module, class and function docstrings.
    """
    ids: set[int] = set()
    for node in ast.walk(tree):
        if isinstance(node, (ast.Module, ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
            if (
                node.body
                and isinstance(node.body[0], ast.Expr)
                and isinstance(node.body[0].value, ast.Constant)
                and isinstance(node.body[0].value.value, str)
            ):
                ids.add(id(node.body[0].value))
    return ids


class _CandleWriteCollector(ast.NodeVisitor):
    """Collect qualified names of functions containing physical writes to ``candles``."""

    def __init__(self, docstring_ids: set[int]) -> None:
        """Initialise the visitor with docstring node IDs to ignore.

        Args:
            docstring_ids: Node IDs of docstring literals that are not SQL.
        """
        self._docstring_ids = docstring_ids
        self._stack: list[str] = []
        self.found: set[str] = set()

    def visit_ClassDef(self, node: ast.ClassDef) -> None:
        """Track enclosing class scope while visiting its body.

        Args:
            node: Class definition node.
        """
        self._stack.append(node.name)
        self.generic_visit(node)
        self._stack.pop()

    def _visit_function(self, node: ast.FunctionDef | ast.AsyncFunctionDef) -> None:
        """Track enclosing function scope while visiting its body.

        Args:
            node: Function or async function definition node.
        """
        self._stack.append(node.name)
        self.generic_visit(node)
        self._stack.pop()

    def visit_FunctionDef(self, node: ast.FunctionDef) -> None:
        """Visit a synchronous function definition.

        Args:
            node: Function definition node.
        """
        self._visit_function(node)

    def visit_AsyncFunctionDef(self, node: ast.AsyncFunctionDef) -> None:
        """Visit an asynchronous function definition.

        Args:
            node: Async function definition node.
        """
        self._visit_function(node)

    def visit_Call(self, node: ast.Call) -> None:
        """Record SQLAlchemy DML calls and ORM ``Candle(...)`` instantiations.

        Args:
            node: Call expression node.
        """
        if isinstance(node.func, ast.Name):
            is_dml = (
                node.func.id in {"insert", "update", "delete"}
                and bool(node.args)
                and _target_is_candle(node.args[0])
            )
            if is_dml or node.func.id == "Candle":
                self.found.add(".".join(self._stack))
        self.generic_visit(node)

    def visit_Constant(self, node: ast.Constant) -> None:
        """Record non-docstring raw SQL write statements targeting ``candles``.

        Args:
            node: Constant literal node.
        """
        if (
            id(node) not in self._docstring_ids
            and isinstance(node.value, str)
            and _RAW_CANDLE_WRITE_RE.search(node.value)
        ):
            self.found.add(".".join(self._stack))


def _discover_candle_write_sites() -> set[tuple[str, str]]:
    """Scan all non-migration source modules for physical writes to ``candles``.

    Returns:
        Set of ``(relative_posix_path, qualified_function_name)`` pairs.
    """
    discovered: set[tuple[str, str]] = set()
    for path in sorted(_SRC_ROOT.rglob("*.py")):
        rel = path.relative_to(_SRC_ROOT).as_posix()
        if rel.startswith("data/migrations/"):
            continue
        tree = ast.parse(path.read_text(encoding="utf-8"))
        collector = _CandleWriteCollector(_docstring_nodes(tree))
        collector.visit(tree)
        for qualname in collector.found:
            discovered.add((rel, qualname))
    return discovered


def _parse_repository_methods() -> dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef]:
    """Parse ``SQLAlchemyRepository`` and ``DatabaseRepository`` method ASTs.

    Returns:
        Mapping from ``(class_name, method_name)`` to the method AST node.
    """
    repo_path = _SRC_ROOT / "data" / "repository.py"
    tree = ast.parse(repo_path.read_text(encoding="utf-8"))
    methods: dict[tuple[str, str], ast.FunctionDef | ast.AsyncFunctionDef] = {}
    for node in tree.body:
        if isinstance(node, ast.ClassDef) and node.name in {
            "SQLAlchemyRepository",
            "DatabaseRepository",
        }:
            for item in node.body:
                if isinstance(item, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    methods[(node.name, item.name)] = item
    return methods


def _called_names(fn: ast.FunctionDef | ast.AsyncFunctionDef) -> set[str]:
    """Return every bare function or attribute method name called inside ``fn``.

    Args:
        fn: Parsed function or method AST node.

    Returns:
        Set of called function and attribute names.
    """
    names: set[str] = set()
    for node in ast.walk(fn):
        if isinstance(node, ast.Call):
            if isinstance(node.func, ast.Name):
                names.add(node.func.id)
            elif isinstance(node.func, ast.Attribute):
                names.add(node.func.attr)
    return names


def _pg_async_repo() -> SQLAlchemyRepository:
    """Build an async repository double reporting PostgreSQL without opening a pool.

    Returns:
        Lightweight ``SQLAlchemyRepository`` whose engine dialect is ``postgresql``.
    """
    repo = SQLAlchemyRepository.__new__(SQLAlchemyRepository)
    repo.engine = MagicMock()
    repo.engine.url.get_dialect.return_value.name = "postgresql"
    return repo


def _pg_sync_repo() -> DatabaseRepository:
    """Build a sync repository double reporting PostgreSQL without opening a pool.

    Returns:
        Lightweight ``DatabaseRepository`` whose engine dialect is ``postgresql``.
    """
    repo = DatabaseRepository.__new__(DatabaseRepository)
    repo.engine = MagicMock()
    repo.engine.dialect.name = "postgresql"
    return repo


def test_candle_instrument_lock_keys_orders_deduplicates_and_maps_to_signed_int4() -> None:
    """Advisory keys are deduplicated, strictly ascending, and signed 32-bit integers.

    Given: An empty iterable and a multi-instrument iterable spanning unsigned CRC-32
        values both below and at-or-above 2**31 with duplicates.
    When: Advisory keys are computed.
    Then: Empty input yields an empty list and non-empty input yields deduplicated,
        ascending signed int4 keys matching the CRC-32 two's-complement conversion.
    """
    assert candle_instrument_lock_keys(()) == []

    low_crc_id = next(
        f"00000000-0000-4000-8000-{index:012x}"
        for index in range(1, 500)
        if zlib.crc32(f"00000000-0000-4000-8000-{index:012x}".encode()) < (1 << 31)
    )
    high_crc_id = next(
        f"00000000-0000-4000-8000-{index:012x}"
        for index in range(1, 500)
        if zlib.crc32(f"00000000-0000-4000-8000-{index:012x}".encode()) >= (1 << 31)
    )

    keys = candle_instrument_lock_keys([low_crc_id, high_crc_id, low_crc_id])
    assert len(keys) == 2
    assert keys[0] < 0 < keys[1]
    assert all(-(1 << 31) <= key <= (1 << 31) - 1 for key in keys)
    assert keys == sorted(keys)


def test_candle_instrument_lock_keys_normalizes_uuid_spellings_and_preserves_non_uuid() -> None:
    """Different spellings of the same UUID collapse to one key; non-UUID ids stay deterministic.

    Given: Canonical lowercase, uppercase, hyphenless, braced, and padded spellings of
        one UUID plus a padded synthetic non-UUID identifier.
    When: Advisory keys are computed.
    Then: All UUID spellings yield one identical signed key and the non-UUID string
        normalizes whitespace deterministically.
    """
    canonical = "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c9d"
    variants = (
        canonical,
        canonical.upper(),
        canonical.replace("-", ""),
        f"{{{canonical.upper()}}}",
        f"  {canonical}  ",
    )
    keys = candle_instrument_lock_keys(variants)
    assert keys == candle_instrument_lock_keys([canonical])
    assert len(keys) == 1

    non_uuid_keys = candle_instrument_lock_keys(["  inst-alpha  ", "inst-alpha"])
    assert len(non_uuid_keys) == 1
    assert non_uuid_keys == candle_instrument_lock_keys(["inst-alpha"])


def test_candle_instrument_lock_sql_variants_and_empty_rejection() -> None:
    """The generated DO block matches mode, budget clamping, and empty-key refusal.

    Given: Ascending signed advisory keys and an empty key list.
    When: Exclusive, shared, budgeted, unbudgeted, and empty statements are built.
    Then: Budgeted statements clamp wait time to any tighter caller ``lock_timeout``
        and restore it, unbudgeted statements omit ``lock_timeout`` changes, modes
        select the right PostgreSQL advisory function, and empty keys raise ``ValueError``.
    """
    keys = [-123456, 789012]
    exclusive_budgeted = candle_instrument_lock_sql(keys, exclusive=True, budgeted=True)
    assert "pg_advisory_xact_lock(k[1], k[2])" in exclusive_budgeted
    narrow = (
        f"[{CANDLE_INSTRUMENT_LOCK_NAMESPACE},-123456],[{CANDLE_INSTRUMENT_LOCK_NAMESPACE},789012]"
    )
    wide = f"[{CANDLE_WIDE_LOCK_NAMESPACE},0]"
    assert f"ARRAY[{wide},{narrow}]::integer[]" in exclusive_budgeted
    assert "previous text := current_setting('lock_timeout');" in exclusive_budgeted
    assert f"{CANDLE_INSTRUMENT_LOCK_BUDGET_MS} * interval '1 millisecond'" in exclusive_budgeted
    assert "ELSE previous::interval END;" in exclusive_budgeted
    assert "USING ERRCODE = 'lock_not_available'" in exclusive_budgeted
    assert "PERFORM set_config('lock_timeout', previous, true);" in exclusive_budgeted

    shared_budgeted = candle_instrument_lock_sql(keys, exclusive=False, budgeted=True)
    assert "pg_advisory_xact_lock_shared(k[1], k[2])" in shared_budgeted
    assert f"ARRAY[{narrow}]::integer[]" in shared_budgeted

    shared_unbudgeted = candle_instrument_lock_sql(keys, exclusive=False, budgeted=False)
    assert "pg_advisory_xact_lock_shared(k[1], k[2])" in shared_unbudgeted
    assert "lock_timeout" not in shared_unbudgeted
    assert "set_config" not in shared_unbudgeted

    exclusive_unbudgeted = candle_instrument_lock_sql(keys, exclusive=True, budgeted=False)
    assert "pg_advisory_xact_lock(k[1], k[2])" in exclusive_unbudgeted
    assert "lock_timeout" not in exclusive_unbudgeted

    with pytest.raises(ValueError, match="at least one key"):
        candle_instrument_lock_sql([], exclusive=True)


@pytest.mark.parametrize("budgeted", [True, False])
def test_a_wide_shared_set_takes_one_key_and_a_reconciler_keeps_every_key(budgeted: bool) -> None:
    """A shared set above the threshold holds one lock; an exclusive one stays complete.

    Given: Key sets at the threshold and one above it.
    When: Their shared and exclusive statements are built.
    Then: The shared set at the threshold lists every instrument key, the one above it
        only the wide key, and the exclusive one the wide key first and then every key.
    """
    wide = f"[{CANDLE_WIDE_LOCK_NAMESPACE},0]"
    at_threshold = list(range(CANDLE_WIDE_LOCK_THRESHOLD))
    above = list(range(CANDLE_WIDE_LOCK_THRESHOLD + 1))
    narrow = candle_instrument_lock_sql(at_threshold, exclusive=False, budgeted=budgeted)
    assert wide not in narrow
    assert narrow.count(f"[{CANDLE_INSTRUMENT_LOCK_NAMESPACE},") == len(at_threshold)
    collapsed = candle_instrument_lock_sql(above, exclusive=False, budgeted=budgeted)
    assert f"ARRAY[{wide}]::integer[]" in collapsed
    complete = candle_instrument_lock_sql(above, exclusive=True, budgeted=budgeted)
    assert f"ARRAY[{wide},[{CANDLE_INSTRUMENT_LOCK_NAMESPACE},0]" in complete
    assert complete.count(f"[{CANDLE_INSTRUMENT_LOCK_NAMESPACE},") == len(above)


@pytest.mark.asyncio
async def test_begin_candle_reconciliation_write_orders_table_before_advisory_locks_on_postgresql() -> (
    None
):
    """PostgreSQL reconciliation fences take the table lock first and advisory locks second.

    Given: A PostgreSQL repository double and a READ COMMITTED async session mock.
    When: ``_begin_candle_reconciliation_write`` runs for a writer, for a
        reconciler, and for each of them with an empty instrument iterable.
    Then: Both take ``ROW EXCLUSIVE`` on the table, the writer then takes shared and the
        reconciler exclusive advisory locks. Without instruments the writer skips the
        advisory block, and the reconciler is refused before it takes any lock.
    """
    repo = _pg_async_repo()
    inst = "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c9d"
    cases = (
        (False, "pg_advisory_xact_lock_shared(k[1], k[2])"),
        (True, "pg_advisory_xact_lock(k[1], k[2])"),
    )

    for exclusive, expected_fn in cases:
        session = AsyncMock(spec=AsyncSession)
        session.info = {}
        session.execute.return_value = MagicMock(
            scalar_one=MagicMock(return_value="read committed")
        )
        await repo._begin_candle_reconciliation_write(
            session,
            sqlite_write_lock=False,
            path="probe",
            instruments=(inst,),
            exclusive=exclusive,
        )
        statements = [str(call.args[0]) for call in session.execute.call_args_list]
        assert len(statements) == 4
        assert statements[0] == "SHOW transaction_isolation"
        assert "lock_timeout" in statements[1]
        assert statements[2] == "LOCK TABLE public.candles IN ROW EXCLUSIVE MODE"
        assert expected_fn in statements[3]

    empty_session = AsyncMock(spec=AsyncSession)
    empty_session.info = {}
    empty_session.execute.return_value = MagicMock(
        scalar_one=MagicMock(return_value="read committed")
    )
    await repo._begin_candle_reconciliation_write(
        empty_session,
        sqlite_write_lock=False,
        path="probe",
        instruments=(),
        exclusive=False,
    )
    assert len(empty_session.execute.call_args_list) == 3

    empty_session.execute.reset_mock()
    with pytest.raises(ValueError, match="requires at least one instrument"):
        await repo._begin_candle_reconciliation_write(
            empty_session, sqlite_write_lock=False, path="probe", instruments=()
        )
    sent = [str(call.args[0]) for call in empty_session.execute.call_args_list]
    assert not any("LOCK TABLE" in statement for statement in sent)


@pytest.mark.asyncio
async def test_supersede_current_candles_locks_table_then_instrument_shared_on_postgresql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``supersede_current_candles`` takes explicit ROW EXCLUSIVE then unbudgeted shared lock.

    Given: A PostgreSQL async repository double with one mocked session.
    When: ``supersede_current_candles`` runs for one instrument.
    Then: It executes ``LOCK TABLE public.candles IN ROW EXCLUSIVE MODE``, then the
        unbudgeted shared advisory lock for that instrument, then the ``UPDATE`` and commit.
    """
    repo = _pg_async_repo()
    session = AsyncMock(spec=AsyncSession)
    session.execute.return_value = MagicMock(rowcount=2)

    @asynccontextmanager
    async def fake_session() -> AsyncIterator[AsyncSession]:
        """Yield the mocked async session."""
        yield session

    monkeypatch.setattr(repo, "session", fake_session)
    inst = "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c9d"
    superseded = await repo.supersede_current_candles(
        instrument_public_id=inst,
        timeframe="1m",
        superseded_at=datetime(2026, 12, 2, 0, 0, tzinfo=UTC),
    )
    assert superseded == 2
    statements = [str(call.args[0]) for call in session.execute.call_args_list]
    assert statements[0] == "LOCK TABLE public.candles IN ROW EXCLUSIVE MODE"
    assert "pg_advisory_xact_lock_shared(k[1], k[2])" in statements[1]
    assert "lock_timeout" not in statements[1]
    assert str(candle_instrument_lock_keys((inst,))[0]) in statements[1]
    assert statements[2].startswith("UPDATE candles")
    session.commit.assert_awaited_once()


def test_delete_exported_closed_candles_and_empty_sync_fence_on_postgresql(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """PostgreSQL archive prune locks table before shared keys and skips locks when empty.

    Given: A PostgreSQL sync repository double and one exported closed candle key.
    When: ``delete_exported_closed_candles`` runs with one key and with no keys, and
        ``_begin_sync_candle_fence`` runs with no instruments.
    Then: Non-empty deletion takes ``ROW EXCLUSIVE`` then unbudgeted shared advisory locks
        before ``DELETE``; empty deletion takes no lock, and the empty sync fence is
        refused before it takes one.
    """
    repo = _pg_sync_repo()
    non_empty_session = MagicMock(spec=SyncSession)
    non_empty_session.execute.return_value = MagicMock(rowcount=1)

    @contextmanager
    def session_for(target: MagicMock) -> Iterator[SyncSession]:
        """Yield the supplied mock synchronous session."""
        yield target

    monkeypatch.setattr(repo, "get_session", lambda: session_for(non_empty_session))
    inst = "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c9d"
    ts = datetime(2026, 12, 1, 0, 1, tzinfo=UTC)
    archive_key: CandleArchiveKey = (
        1,
        "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c00",
        ts,
        datetime(2026, 12, 1, 0, 2, tzinfo=UTC),
        "0195b6c4-8f2e-7a1d-9c3b-4e5f6a7b8c11",
        1,
        inst,
        datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
        "1m",
    )
    assert repo.delete_exported_closed_candles([archive_key]) == 1
    statements = [str(call.args[0]) for call in non_empty_session.execute.call_args_list]
    assert statements[0] == "LOCK TABLE public.candles IN ROW EXCLUSIVE MODE"
    assert "pg_advisory_xact_lock_shared(k[1], k[2])" in statements[1]
    assert "lock_timeout" not in statements[1]
    assert str(candle_instrument_lock_keys((inst,))[0]) in statements[1]
    assert statements[2].startswith("DELETE FROM candles")
    non_empty_session.commit.assert_called_once()

    empty_session = MagicMock(spec=SyncSession)
    monkeypatch.setattr(repo, "get_session", lambda: session_for(empty_session))
    assert repo.delete_exported_closed_candles([]) == 0
    empty_session.execute.assert_not_called()
    empty_session.commit.assert_called_once()

    fence_session = MagicMock(spec=SyncSession)
    fence_session.info = {}
    fence_session.execute.return_value = MagicMock(
        scalar_one=MagicMock(return_value="read committed")
    )
    with pytest.raises(ValueError, match="requires at least one instrument"):
        repo._begin_sync_candle_fence(fence_session, ())
    sent = [str(call.args[0]) for call in fence_session.execute.call_args_list]
    assert not any("LOCK TABLE" in statement for statement in sent)


def test_every_candle_writer_in_src_is_inventoried_and_fenced() -> None:
    """Every physical ``candles`` writer in ``src/snapper`` belongs to the fenced manifest.

    Given: The complete AST of all non-migration source modules under ``src/snapper``.
    When: Every physical ``Candle`` write site is discovered and every documented candle
        writer and fenced read in ``_CANDLE_OPERATION_LOCK_SPECS`` is inspected.
    Then: No undocumented ``Candle`` writer exists anywhere in ``src/snapper``, every
        manifested operation exists with its declared lock contract, and
        every entry point invokes its declared fencing path.
    """
    discovered = _discover_candle_write_sites()
    assert discovered == _EXPECTED_PHYSICAL_WRITE_SITES

    repo_methods = _parse_repository_methods()
    owners = {
        "SQLAlchemyRepository": SQLAlchemyRepository,
        "DatabaseRepository": DatabaseRepository,
    }
    for spec in _CANDLE_OPERATION_LOCK_SPECS:
        assert hasattr(owners[spec.owner], spec.method)
        assert spec.advisory_mode in {"shared", "exclusive"}
        assert spec.table_mode == "ROW EXCLUSIVE"
        method_ast = repo_methods[(spec.owner, spec.method)]
        assert spec.fence_callee in _called_names(method_ast)

    assert "_begin_candle_reconciliation_write" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_prepare_live_candle_write")]
    )
    assert "_prepare_live_candle_write" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_canonical_candle_public_id_in_session")]
    )
    assert "_prepare_live_candle_write" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_canonical_candle_public_ids_in_session")]
    )
    assert "_insert_missing_candles_in_session" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_repair_missing_candles")]
    )
    assert "_begin_candle_reconciliation_write" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_apply_false_zero_corrections")]
    )
    assert "_begin_candle_reconciliation_write" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_insert_missing_candles_in_session")]
    )
    assert "candle_fence_sql" in _called_names(
        repo_methods[("SQLAlchemyRepository", "_begin_candle_reconciliation_write")]
    )
    assert "candle_fence_sql" in _called_names(
        repo_methods[("DatabaseRepository", "_begin_sync_candle_fence")]
    )
