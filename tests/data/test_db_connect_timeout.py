"""Verify optional PostgreSQL connection timeout parsing and wiring."""

from unittest.mock import MagicMock

import pytest

from snapper.data import repository as repository_module
from snapper.data.repository import ENV_VARS
from snapper.data.repository import SQLAlchemyRepository
from snapper.data.repository import _parse_db_connect_timeout


def test_env_vars_exports_db_connect_timeout() -> None:
    """Export ``DB_CONNECT_TIMEOUT_S`` in the repository environment contract.

    Given: The repository module's ``ENV_VARS`` frozenset.
    When: Callers inspect exported PostgreSQL engine environment keys.
    Then: ``DB_CONNECT_TIMEOUT_S`` is included.
    """
    assert "DB_CONNECT_TIMEOUT_S" in ENV_VARS


def test_postgres_connect_timeout_unset_leaves_driver_default(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Leave ``connect_args['timeout']`` unset when ``DB_CONNECT_TIMEOUT_S`` is absent.

    Given: ``DB_CONNECT_TIMEOUT_S`` is unset in the environment.
    When: A PostgreSQL ``SQLAlchemyRepository`` constructs its engine.
    Then: ``connect_args`` omits ``timeout`` so asyncpg keeps its default.
    """
    captured: dict[str, object] = {}

    def fake_create_async_engine(url: str, **kwargs: object) -> MagicMock:
        captured["url"] = url
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.delenv("DB_CONNECT_TIMEOUT_S", raising=False)
    monkeypatch.setattr(repository_module, "create_async_engine", fake_create_async_engine)
    monkeypatch.setattr(
        repository_module, "async_sessionmaker", lambda *args, **kwargs: MagicMock()
    )

    SQLAlchemyRepository("postgresql+asyncpg://user:pass@db.example/snapper")

    connect_args = captured["connect_args"]
    assert isinstance(connect_args, dict)
    assert "timeout" not in connect_args
    assert "command_timeout" not in connect_args


@pytest.mark.parametrize(("raw", "expected"), [("10", 10.0), ("2.5", 2.5)])
def test_postgres_connect_timeout_sets_asyncpg_timeout(
    monkeypatch: pytest.MonkeyPatch,
    raw: str,
    expected: float,
) -> None:
    """Pass validated ``DB_CONNECT_TIMEOUT_S`` to asyncpg without setting command timeout.

    Given: ``DB_CONNECT_TIMEOUT_S`` is set to a positive finite number.
    When: A PostgreSQL ``SQLAlchemyRepository`` constructs its engine.
    Then: ``connect_args['timeout']`` matches the parsed float and
        ``command_timeout`` remains absent.
    """
    captured: dict[str, object] = {}

    def fake_create_async_engine(url: str, **kwargs: object) -> MagicMock:
        del url
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setenv("DB_CONNECT_TIMEOUT_S", raw)
    monkeypatch.setattr(repository_module, "create_async_engine", fake_create_async_engine)
    monkeypatch.setattr(
        repository_module, "async_sessionmaker", lambda *args, **kwargs: MagicMock()
    )

    SQLAlchemyRepository("postgresql+asyncpg://user:pass@db.example/snapper")

    connect_args = captured["connect_args"]
    assert isinstance(connect_args, dict)
    assert connect_args["timeout"] == expected
    assert "command_timeout" not in connect_args


def test_sqlite_ignores_db_connect_timeout(monkeypatch: pytest.MonkeyPatch) -> None:
    """Keep SQLite busy timeout unchanged even when ``DB_CONNECT_TIMEOUT_S`` is invalid.

    Given: ``DB_CONNECT_TIMEOUT_S`` is set to an invalid value in the environment.
    When: An in-memory SQLite ``SQLAlchemyRepository`` initializes.
    Then: SQLite keeps ``timeout=30`` and does not read the PostgreSQL timeout.
    """
    captured: dict[str, object] = {}

    def fake_create_async_engine(url: str, **kwargs: object) -> MagicMock:
        del url
        captured.update(kwargs)
        return MagicMock()

    monkeypatch.setenv("DB_CONNECT_TIMEOUT_S", "invalid")
    monkeypatch.setattr(repository_module, "create_async_engine", fake_create_async_engine)
    monkeypatch.setattr(repository_module, "_register_sqlite_fk_pragma", lambda _engine: None)
    monkeypatch.setattr(
        repository_module, "async_sessionmaker", lambda *args, **kwargs: MagicMock()
    )

    SQLAlchemyRepository("sqlite+aiosqlite:///:memory:")

    connect_args = captured["connect_args"]
    assert isinstance(connect_args, dict)
    assert connect_args["timeout"] == 30


@pytest.mark.parametrize("raw", ["", "0", "-1", "nan", "inf", "-inf", "abc"])
def test_invalid_db_connect_timeout_raises_value_error(
    monkeypatch: pytest.MonkeyPatch,
    raw: str,
) -> None:
    """Fail fast when ``DB_CONNECT_TIMEOUT_S`` is non-numeric, non-finite, or non-positive.

    Given: ``DB_CONNECT_TIMEOUT_S`` contains an invalid value.
    When: ``_parse_db_connect_timeout`` parses it.
    Then: ``ValueError`` naming ``DB_CONNECT_TIMEOUT_S`` is raised.
    """
    monkeypatch.setenv("DB_CONNECT_TIMEOUT_S", raw)
    with pytest.raises(ValueError, match="DB_CONNECT_TIMEOUT_S"):
        _parse_db_connect_timeout()
