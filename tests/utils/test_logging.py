"""Unit tests for Snapper logging utilities."""

import asyncio
import json
import logging as stdlib_logging
import sys
from collections.abc import Callable
from collections.abc import Mapping
from datetime import UTC
from datetime import datetime
from io import StringIO
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from typing import TextIO
from typing import cast

import pytest
from loguru import logger

from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.infrastructure.logging.handlers import InterceptStdLogHandler
from snapper.utils import logging
from snapper.utils import logging as log_utils


def test_filter_cancelled_errors() -> None:
    """Test _filter_cancelled_errors filters CancelledError.

    Given: log records with and without CancelledError,
    When: applying _filter_cancelled_errors,
    Then: CancelledError records return False, others return True.
    """
    filter_fn = cast(
        Callable[[dict[str, object]], bool],
        logging.__dict__["_filter_cancelled_errors"],
    )
    record_with_cancelled: dict[str, object] = {
        "exception": type("ExcInfo", (), {"type": asyncio.CancelledError}),
    }
    assert not filter_fn(record_with_cancelled)
    record_without_cancelled: dict[str, object] = {"exception": None}
    assert filter_fn(record_without_cancelled)


def test_intercept_handler_emits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test InterceptStdLogHandler emits to Loguru.

    Given: stdlib log record with INFO level,
    When: handler.emit is called,
    Then: Loguru receives message with correct level and module.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.calls: list[tuple[str, str]] = []
            self.depth: int | None = None
            self.exception: Any = None
            self.module: str | None = None

        def bind(self, **kwargs: Any) -> DummyLogger:
            self.module = kwargs.get("module")
            return self

        def opt(self, *, depth: int, exception: Any) -> DummyLogger:
            self.depth = depth
            self.exception = exception
            return self

        def log(self, level: str, message: str) -> None:
            self.calls.append((level, message))

    dummy_logger = DummyLogger()
    monkeypatch.setattr("snapper.infrastructure.logging.handlers.logger", dummy_logger)
    handler = InterceptStdLogHandler()
    record = stdlib_logging.makeLogRecord({"msg": "hello", "levelname": "INFO", "module": "tests"})
    handler.emit(record)
    assert dummy_logger.calls == [("INFO", "hello")]
    assert dummy_logger.module == "tests"
    assert dummy_logger.depth == 6


def test_setup_logging_json_and_file(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Test setup_logging with JSON mode and file output.

    Given: mocked logger and tmp_path for log file,
    When: calling setup_logging with json_logs=True and logfile,
    Then: sinks configured for JSON format and file output.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.remove_called = False
            self.add_calls: list[dict[str, Any]] = []
            self.extra: dict[str, Any] = {}

        def remove(self) -> None:
            self.remove_called = True

        def configure(self, **kwargs: Any) -> None:
            if "extra" in kwargs:
                self.extra.update(kwargs["extra"])

        def add(self, sink: Any, *args: Any, **kwargs: Any) -> int:
            call = {"sink": sink}
            call.update(kwargs)
            self.add_calls.append(call)
            return 1

    dummy_logger = DummyLogger()
    monkeypatch.setattr(logging, "logger", dummy_logger)
    basic_config_called: dict[str, Any] = {}

    def fake_basic_config(**kwargs: Any) -> None:
        basic_config_called.update(kwargs)

    monkeypatch.setattr(stdlib_logging, "basicConfig", fake_basic_config)
    made_directories: list[str] = []

    def fake_makedirs(path: str, *, exist_ok: bool) -> None:
        made_directories.append(path)
        assert exist_ok
        Path(path).mkdir(parents=True, exist_ok=exist_ok)

    monkeypatch.setattr("snapper.utils.logging.os.makedirs", fake_makedirs)
    log_file: Path = tmp_path / "logs" / "snapper.log"
    logging.setup_logging(level="DEBUG", json_logs=True, logfile=str(log_file))
    handler_constructor = basic_config_called["handlers"][0]
    assert isinstance(handler_constructor, InterceptStdLogHandler)
    assert dummy_logger.remove_called
    assert dummy_logger.extra == {"context": "main"}
    assert len(dummy_logger.add_calls) == 2
    first_call = dummy_logger.add_calls[0]
    assert callable(first_call["sink"])
    assert first_call["level"] == "DEBUG"
    filter_callable = first_call["filter"]
    assert filter_callable is logging.__dict__["_filter_cancelled_errors"]
    assert callable(first_call["format"])
    format_callable = cast(Callable[[Mapping[str, Any]], str], first_call["format"])
    sample_record: dict[str, Any] = {
        "time": datetime(2024, 1, 1, tzinfo=UTC),
        "level": SimpleNamespace(name="INFO"),
        "message": "sample-message",
        "module": "tests",
        "function": "format_check",
        "line": 1,
    }
    logging.set_log_context("json_sample")
    serialized = format_callable(sample_record)
    parsed_serialized = json.loads(serialized)
    assert parsed_serialized["message"] == "sample-message"
    assert parsed_serialized["level"] == "INFO"
    assert parsed_serialized["context"] == "json_sample"
    logging.set_log_context("main")
    second_call = dummy_logger.add_calls[1]
    assert callable(second_call["sink"])
    assert "rotation" not in second_call or second_call.get("rotation") is None
    assert made_directories == [str(log_file.parent)]


def test_add_file_logging_creates_parent_before_registering_sink(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    """File logging creates a fresh parent before the sink can open the file.

    Given a logfile nested below a parent directory that does not exist,
    When the file sink is registered,
    Then the parent directory already exists at registration time.
    """
    log_file = tmp_path / "data" / "log" / "snapper" / "snapper.log"
    parent_states: list[bool] = []

    def _fake_add(sink: object, **kwargs: object) -> int:
        assert callable(sink)
        assert kwargs["level"] == "INFO"
        parent_states.append(log_file.parent.is_dir())
        return 1

    monkeypatch.setattr(log_utils.logger, "add", _fake_add)
    log_utils._add_file_logging("INFO", str(log_file), diagnose=True)
    assert parent_states == [True]


def test_setup_logging_hides_exception_locals_when_diagnose_is_disabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """The egress process can force Loguru diagnose and backtrace off.

    Given a mocked Loguru logger,
    When setup_logging runs with diagnose false,
    Then every registered sink disables diagnose and backtrace.
    """
    add_calls: list[dict[str, object]] = []

    def remove() -> None:
        return None

    def configure(**kwargs: object) -> None:
        assert kwargs["extra"] == {"context": "main"}

    def add(sink: object, **kwargs: object) -> int:
        assert sink is not None
        add_calls.append(kwargs)
        return 1

    monkeypatch.setattr(log_utils.logger, "remove", remove)
    monkeypatch.setattr(log_utils.logger, "configure", configure)
    monkeypatch.setattr(log_utils.logger, "add", add)
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=None, diagnose=False)
    assert add_calls
    for kwargs in add_calls:
        assert kwargs["diagnose"] is False
        assert kwargs["backtrace"] is False
    add_calls.clear()
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=None, diagnose=False)
    assert add_calls
    for kwargs in add_calls:
        assert kwargs["diagnose"] is False
        assert kwargs["backtrace"] is False
        assert kwargs["colorize"] is False


def test_setup_logging_clears_third_party_handlers(monkeypatch: pytest.MonkeyPatch) -> None:
    """setup_logging strips handlers from every pre-existing named logger.

    Given: a third-party library installed its own handler (e.g.
        ``rich.logging.RichHandler`` registered transitively at import
        time, observed via ``python-kraken-sdk`` ``_recover_subscriptions``
        consuming >50% of GIL time on rich.table rendering),
    When: ``setup_logging`` runs,
    Then: every pre-existing named logger has its handlers cleared and
        ``propagate`` re-enabled so log records route through the
        single :class:`InterceptStdLogHandler` on root.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.add_calls: list[dict[str, Any]] = []
            self.extra: dict[str, Any] = {}

        def remove(self) -> None:
            return None

        def configure(self, **kwargs: Any) -> None:
            if "extra" in kwargs:
                self.extra.update(kwargs["extra"])

        def add(self, sink: Any, *args: Any, **kwargs: Any) -> int:
            call = {"sink": sink}
            call.update(kwargs)
            self.add_calls.append(call)
            return 1

    monkeypatch.setattr(logging, "logger", DummyLogger())
    monkeypatch.setattr(stdlib_logging, "basicConfig", lambda **_kwargs: None)
    third_party_logger = stdlib_logging.getLogger("kraken.spot.websocket.connectors_for_test")
    sentinel_handler = stdlib_logging.NullHandler()
    third_party_logger.addHandler(sentinel_handler)
    third_party_logger.propagate = False
    try:
        logging.setup_logging(level="INFO", json_logs=False, logfile=None)
        assert sentinel_handler not in third_party_logger.handlers
        assert third_party_logger.handlers == []
        assert third_party_logger.propagate is True
    finally:
        third_party_logger.handlers = []
        third_party_logger.propagate = True


def test_setup_logging_plain_text(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test setup_logging with plain text mode.

    Given: mocked logger,
    When: calling setup_logging with json_logs=False,
    Then: single sink configured with message format.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.remove_called = False
            self.add_calls: list[dict[str, Any]] = []
            self.extra: dict[str, Any] = {}

        def remove(self) -> None:
            self.remove_called = True

        def configure(self, **kwargs: Any) -> None:
            if "extra" in kwargs:
                self.extra.update(kwargs["extra"])

        def add(self, sink: Any, *args: Any, **kwargs: Any) -> int:
            call = {"sink": sink}
            call.update(kwargs)
            self.add_calls.append(call)
            return 1

    dummy_logger = DummyLogger()
    monkeypatch.setattr(logging, "logger", dummy_logger)

    def fake_basic_config(**_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(stdlib_logging, "basicConfig", fake_basic_config)
    logging.setup_logging(level="INFO", json_logs=False, logfile=None)
    assert dummy_logger.remove_called
    assert dummy_logger.extra == {"context": "main"}
    assert len(dummy_logger.add_calls) == 1
    first_call = dummy_logger.add_calls[0]
    assert callable(first_call["sink"])
    assert first_call["level"] == "INFO"
    assert first_call["format"] == "{message}" or callable(first_call["format"])


@pytest.mark.parametrize(
    ("json_logs", "tty"),
    [(True, False), (False, False), (False, True)],
)
def test_setup_logging_can_reserve_stdout_for_machine_output(
    monkeypatch: pytest.MonkeyPatch,
    json_logs: bool,
    tty: bool,
) -> None:
    """Every console formatter can route its rendered line to stderr.

    Given: JSON, plain non-TTY, or colorized TTY logging in machine mode.
    When: The selected Loguru sink emits one record.
    Then: Standard error receives it and standard output remains untouched.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.sinks: list[object] = []

        def remove(self) -> None:
            return None

        def configure(self, **kwargs: object) -> None:
            del kwargs

        def add(self, sink: object, *args: object, **kwargs: object) -> int:
            del args, kwargs
            self.sinks.append(sink)
            return 1

    class CapturedStderr(StringIO):
        def isatty(self) -> bool:
            return tty

    dummy_logger = DummyLogger()
    stdout = StringIO()
    stderr = CapturedStderr()
    monkeypatch.setattr(logging, "logger", dummy_logger)
    monkeypatch.setattr(stdlib_logging, "basicConfig", lambda **_kwargs: None)
    monkeypatch.setattr("sys.stdout", stdout)
    monkeypatch.setattr("sys.stderr", stderr)
    logging.setup_logging(
        level="INFO",
        json_logs=json_logs,
        logfile=None,
        console_to_stderr=True,
    )
    assert len(dummy_logger.sinks) == 1
    sink = cast(Callable[[object], None], dummy_logger.sinks[0])
    if json_logs:
        sink("machine-log\n")
    else:
        sink(
            SimpleNamespace(
                record={
                    "time": datetime(2026, 8, 26, tzinfo=UTC),
                    "level": SimpleNamespace(name="INFO"),
                    "process": 123,
                    "module": "tests",
                    "function": "machine_mode",
                    "line": 1,
                    "message": "machine-log",
                    "exception": None,
                }
            )
        )
    assert "machine-log" in stderr.getvalue()
    assert stdout.getvalue() == ""


def test_format_message_appends_exception(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test format_message appends exception traceback.

    Given: log record with RuntimeError exception,
    When: sink processes record,
    Then: output contains RuntimeError and message text.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.remove_called = False
            self.add_calls: list[dict[str, Any]] = []
            self.extra: dict[str, Any] = {}

        def remove(self) -> None:
            self.remove_called = True

        def configure(self, **kwargs: Any) -> None:
            if "extra" in kwargs:
                self.extra.update(kwargs["extra"])

        def add(self, sink: Any, *args: Any, **kwargs: Any) -> int:
            call = {"sink": sink}
            call.update(kwargs)
            self.add_calls.append(call)
            return 1

    class DummyStdout:
        def isatty(self) -> bool:
            return False

    dummy_logger = DummyLogger()
    monkeypatch.setattr(logging, "logger", dummy_logger)

    def fake_basic_config(**_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(stdlib_logging, "basicConfig", fake_basic_config)
    monkeypatch.setattr("sys.stdout", DummyStdout())
    captured: list[str] = []

    def fake_print(text: str, *, end: str = "") -> None:
        captured.append(text)

    monkeypatch.setattr("builtins.print", fake_print)
    logging.setup_logging(level="INFO", json_logs=False, logfile=None)
    assert dummy_logger.add_calls, "Expected at least one sink to be registered"
    sink_callable = dummy_logger.add_calls[0]["sink"]
    exception_info: SimpleNamespace | None = None
    try:
        raise RuntimeError("format-failure")
    except RuntimeError as exc:
        exception_info = SimpleNamespace(type=type(exc), value=exc, traceback=exc.__traceback__)
    assert exception_info is not None
    record: dict[str, Any] = {
        "time": datetime.now(UTC),
        "level": SimpleNamespace(name="ERROR"),
        "process": 5678,
        "module": "tests",
        "function": "test_format_message_appends_exception",
        "line": 123,
        "message": "something broke",
        "exception": exception_info,
    }
    sink_callable(SimpleNamespace(record=record))
    assert any("RuntimeError" in entry for entry in captured)
    assert any("format-failure" in entry for entry in captured)


def test_format_message_exception_without_type_value(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test format_message handles exception without type/value attrs.

    Given: log record with string exception (no type/value),
    When: sink processes record,
    Then: output contains message without crash.
    """

    class DummyLogger:
        def __init__(self) -> None:
            self.remove_called = False
            self.add_calls: list[dict[str, Any]] = []
            self.extra: dict[str, Any] = {}

        def remove(self) -> None:
            self.remove_called = True

        def configure(self, **kwargs: Any) -> None:
            if "extra" in kwargs:
                self.extra.update(kwargs["extra"])

        def add(self, sink: Any, *args: Any, **kwargs: Any) -> int:
            call = {"sink": sink}
            call.update(kwargs)
            self.add_calls.append(call)
            return 1

    class DummyStdout:
        def isatty(self) -> bool:
            return False

    dummy_logger = DummyLogger()
    monkeypatch.setattr(logging, "logger", dummy_logger)

    def fake_basic_config(**_kwargs: Any) -> None:
        return None

    monkeypatch.setattr(stdlib_logging, "basicConfig", fake_basic_config)
    monkeypatch.setattr("sys.stdout", DummyStdout())
    captured: list[str] = []

    def fake_print(text: str, *, end: str = "") -> None:
        captured.append(text)

    monkeypatch.setattr("builtins.print", fake_print)
    logging.setup_logging(level="INFO", json_logs=False, logfile=None)
    assert dummy_logger.add_calls, "Expected at least one sink to be registered"
    sink_callable = dummy_logger.add_calls[0]["sink"]
    record: dict[str, Any] = {
        "time": datetime.now(UTC),
        "level": SimpleNamespace(name="ERROR"),
        "process": 5678,
        "module": "tests",
        "function": "test_format_message_exception_without_type_value",
        "line": 123,
        "message": "error without proper exception",
        "exception": "just a string, no type/value",
    }
    sink_callable(SimpleNamespace(record=record))
    assert any("error without proper exception" in entry for entry in captured)


def test_set_log_context(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test set_log_context and get_log_context.

    Given: logging module,
    When: setting context to various values,
    Then: get_log_context returns the set value.
    """
    logging.set_log_context("test_service")
    assert logging.get_log_context() == "test_service"
    logging.set_log_context("another_service")
    assert logging.get_log_context() == "another_service"


def test_setup_logging_color_sink_when_tty(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test colorized sink when terminal is TTY.

    Given: mocked stdout with isatty=True,
    When: calling setup_logging and logging messages,
    Then: captured output contains colorized log entries.
    """

    class DummyStdout:
        def isatty(self) -> bool:
            return True

    captured: list[str] = []

    def fake_print(*args: Any, **kwargs: Any) -> None:
        text = "".join(cast(str, arg) for arg in args)
        if text:
            captured.append(text)

    monkeypatch.setattr("sys.stdout", DummyStdout())
    monkeypatch.setattr("builtins.print", fake_print)
    logger.remove()
    logging.setup_logging(level="INFO", json_logs=False, logfile=None)
    logger.info("tty-color-test")
    logger.warning("tty-warning")
    assert captured, "Expected colorized sink to emit output when terminal supports TTY"
    assert any("tty-warning" in entry for entry in captured)
    assert any("WARNING" in entry for entry in captured)
    logger.remove()


def test_colorize_record_includes_exception_traceback() -> None:
    """Test _colorize_record includes exception traceback.

    Given: log record with ValueError exception,
    When: calling _colorize_record,
    Then: output contains exception type, message, and context.
    """
    colorize = cast(
        Callable[[Mapping[str, Any]], str],
        logging.__dict__["_colorize_record"],
    )
    logging.set_log_context("exception_test")
    exception_info: SimpleNamespace | None = None
    try:
        raise ValueError("boom")
    except ValueError as exc:
        exception_info = SimpleNamespace(
            type=type(exc),
            value=exc,
            traceback=exc.__traceback__,
        )
    assert exception_info is not None
    record: dict[str, Any] = {
        "time": datetime.now(UTC),
        "level": SimpleNamespace(name="ERROR"),
        "process": 1234,
        "module": "tests",
        "function": "test_colorize",
        "line": 42,
        "message": "boom",
        "exception": exception_info,
    }
    output = colorize(record)
    assert "ValueError" in output
    assert "boom" in output
    assert "exception_test" in output
    logging.set_log_context("main")


def test_colorize_record_exception_without_type_value_attrs() -> None:
    """Test _colorize_record with exception lacking type/value attrs.

    Given: log record with string exception (no attrs),
    When: calling _colorize_record,
    Then: output contains message and context without crash.
    """
    colorize = cast(
        Callable[[Mapping[str, Any]], str],
        logging.__dict__["_colorize_record"],
    )
    logging.set_log_context("branch_test")
    record: dict[str, Any] = {
        "time": datetime.now(UTC),
        "level": SimpleNamespace(name="ERROR"),
        "process": 1234,
        "module": "tests",
        "function": "test_colorize",
        "line": 42,
        "message": "error occurred",
        "exception": "some exception text without attrs",
    }
    output = colorize(record)
    assert "error occurred" in output
    assert "branch_test" in output
    logging.set_log_context("main")


def test_get_context_bg_color_cached() -> None:
    """Test _get_context_bg_color caches results.

    Given: context string,
    When: calling _get_context_bg_color twice,
    Then: same ANSI color code returned both times.
    """
    first = log_utils._get_context_bg_color("ctx-test")
    second = log_utils._get_context_bg_color("ctx-test")
    assert first == second
    assert first.startswith("\033[48;2;")


def test_truncate_shortens_long_text() -> None:
    """Long context labels are truncated to the configured width.

    Given a context string longer than the display width,
    When the logging formatter truncates it,
    Then the result contains exactly the leading width characters.
    """
    assert log_utils._truncate("context-label-that-is-too-long") == "context-label-th"


def test_filter_cancelled_errors_filters_cancelled() -> None:
    """Test _filter_cancelled_errors with explicit types.

    Given: records with CancelledError and RuntimeError,
    When: applying filter function,
    Then: CancelledError filtered out, RuntimeError passes.
    """
    cancelled_record = {
        "exception": SimpleNamespace(type=asyncio.CancelledError, value=None, traceback=None)
    }
    other_record = {"exception": SimpleNamespace(type=RuntimeError, value=None, traceback=None)}
    assert log_utils._filter_cancelled_errors(cancelled_record) is False
    assert log_utils._filter_cancelled_errors(other_record) is True


def test_get_context_bg_color_covers_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test _get_context_bg_color covers CRC32 hash branches.

    Given: mocked zlib.crc32 returning different values,
    When: calling _get_context_bg_color with different contexts,
    Then: different color codes generated for each branch.
    """
    log_utils._CONTEXT_COLOR_CACHE.clear()

    def _crc32_factory(value: int) -> Callable[[bytes], int]:
        return lambda _: value

    zlib_mod = log_utils.zlib
    monkeypatch.setattr(zlib_mod, "crc32", _crc32_factory(10))
    color1 = log_utils._get_context_bg_color("ctx-10")
    monkeypatch.setattr(zlib_mod, "crc32", _crc32_factory(150))
    color2 = log_utils._get_context_bg_color("ctx-150")
    monkeypatch.setattr(zlib_mod, "crc32", _crc32_factory(270))
    color3 = log_utils._get_context_bg_color("ctx-270")
    assert color1 != color2 != color3


def test_setup_logging_json_logs_executes_serializer(monkeypatch: pytest.MonkeyPatch) -> None:
    """Test setup_logging JSON mode executes serializer.

    Given: mocked logger.add that invokes sink,
    When: calling setup_logging with json_logs=True,
    Then: JSON serializer executes without error.
    """

    def _fake_add(sink: object, **_: object) -> None:
        if callable(sink):
            cast(Callable[[str], object], sink)("{}")

    logger_obj = log_utils.logger
    monkeypatch.setattr(logger_obj, "add", _fake_add)
    log_utils.setup_logging(json_logs=True)
    logger_obj.info("json-log-test")


def test_setup_logging_file_sink_executes(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    """Test setup_logging file sink writes to file.

    Given: tmp_path for log file and mocked logger,
    When: calling setup_logging with logfile and invoking sink,
    Then: log file created with message content.
    """
    log_file = tmp_path / "test.log"
    sinks_captured: list[object] = []

    def _fake_add(sink: object, **_: object) -> int:
        sinks_captured.append(sink)
        return 1

    class FakeRecord:
        def __init__(self) -> None:
            self.record = {
                "time": datetime(2024, 1, 1, tzinfo=UTC),
                "level": SimpleNamespace(name="INFO"),
                "message": "test-file-log",
                "module": "tests",
                "function": "test_fn",
                "line": 42,
                "process": 12345,
                "exception": None,
            }

    logger_obj = log_utils.logger
    monkeypatch.setattr(logger_obj, "add", _fake_add)
    monkeypatch.setattr(logger_obj, "remove", lambda: None)
    monkeypatch.setattr(logger_obj, "configure", lambda **_: None)
    monkeypatch.setattr(stdlib_logging, "basicConfig", lambda **_: None)

    log_utils.setup_logging(level="INFO", json_logs=False, logfile=str(log_file))

    file_sink = sinks_captured[-1]
    assert callable(file_sink)

    file_sink(FakeRecord())

    assert log_file.exists()
    content = log_file.read_text()
    assert "test-file-log" in content


def test_is_file_sink_ready_default_false() -> None:
    """Spec — fresh-import default is ``False`` until ``setup_logging`` runs.

    Given: a process that has not yet wired the file sink,
    When: ``is_file_sink_ready()`` is called,
    Then: it returns False.
    """
    saved = log_utils._FILE_SINK_READY[0]
    log_utils._FILE_SINK_READY[0] = False
    try:
        assert log_utils.is_file_sink_ready() is False
    finally:
        log_utils._FILE_SINK_READY[0] = saved


def test_is_file_sink_ready_true_after_setup_with_logfile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Spec — ``setup_logging(..., logfile=path)`` flips the sink-ready flag.

    Given: ``_FILE_SINK_READY[0] = False`` before the call,
    When: ``setup_logging`` probes a writable logfile and registers the sink,
    Then: ``is_file_sink_ready()`` returns True.
    """
    saved = log_utils._FILE_SINK_READY[0]
    log_utils._FILE_SINK_READY[0] = False

    def _noop_makedirs(path: str, *, exist_ok: bool) -> None:
        assert exist_ok

    monkeypatch.setattr("snapper.utils.logging.os.makedirs", _noop_makedirs)
    log_file: Path = tmp_path / "test-snapper.log"
    try:
        log_utils.setup_logging(level="INFO", json_logs=False, logfile=str(log_file))
        assert log_utils.is_file_sink_ready() is True
    finally:
        log_utils._FILE_SINK_READY[0] = saved


def test_is_file_sink_ready_unchanged_when_no_logfile(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """Spec — ``setup_logging`` without ``logfile`` does NOT flip the flag.

    Given: ``_FILE_SINK_READY[0] = False`` before the call,
    When: ``setup_logging`` runs with ``logfile=None`` (the path used
        by tests that exercise text/JSON formatters in isolation),
    Then: setup completes and ``is_file_sink_ready()`` still returns False.
    """
    saved = log_utils._FILE_SINK_READY[0]
    log_utils._FILE_SINK_READY[0] = False
    monkeypatch.setitem(log_utils.__dict__, "_LOGGING_SETUP_COMPLETE", [False])

    def _noop_makedirs(path: str, *, exist_ok: bool) -> None:
        assert exist_ok

    monkeypatch.setattr("snapper.utils.logging.os.makedirs", _noop_makedirs)
    try:
        log_utils.setup_logging(level="INFO", json_logs=False, logfile=None)
        assert log_utils.is_file_sink_ready() is False
        assert log_utils.is_logging_setup_complete() is True
    finally:
        log_utils._FILE_SINK_READY[0] = saved


def test_is_file_sink_ready_resets_when_reconfigured_without_logfile(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Spec — re-running ``setup_logging`` with ``logfile=None`` clears stale True.

    Given: a prior ``setup_logging(..., logfile=path)`` left
        ``_FILE_SINK_READY[0] = True``,
    When: ``setup_logging`` is invoked again with ``logfile=None``
        (which begins by removing every loguru sink, including the
        previously installed file sink),
    Then: ``is_file_sink_ready()`` returns False for the new configuration.
    """
    saved = log_utils._FILE_SINK_READY[0]

    def _noop_makedirs(path: str, *, exist_ok: bool) -> None:
        assert exist_ok

    monkeypatch.setattr("snapper.utils.logging.os.makedirs", _noop_makedirs)
    log_file: Path = tmp_path / "transient.log"
    try:
        log_utils.setup_logging(level="INFO", json_logs=False, logfile=str(log_file))
        assert log_utils.is_file_sink_ready() is True
        log_utils.setup_logging(level="INFO", json_logs=False, logfile=None)
        assert log_utils.is_file_sink_ready() is False
    finally:
        log_utils._FILE_SINK_READY[0] = saved


def test_resolve_subprocess_logfile_uses_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """``resolve_subprocess_logfile`` returns the ``SNAPPER_LOG_FILE`` value.

    Given the container entry point exported its logfile in
        ``LOGFILE_ENV_VAR``,
    When a spawned subprocess calls ``resolve_subprocess_logfile``,
    Then it returns that value so the child logs to its container's
        dedicated file under ``data/log/snapper-feed``.
    """
    configured = "data/log/snapper-feed/snapper-feed.log"
    monkeypatch.setenv(log_utils.LOGFILE_ENV_VAR, configured)
    assert log_utils.resolve_subprocess_logfile() == configured


@pytest.mark.parametrize(
    "configured_logfile",
    ("../outside.log", "data/log/snapper-feed", "data/log/./outside.log", " snapper-feed.log "),
)
def test_resolve_subprocess_logfile_rejects_invalid_environment(
    monkeypatch: pytest.MonkeyPatch,
    configured_logfile: str,
) -> None:
    """Subprocess logfile resolution rejects unsafe environment values.

    Given an invalid or traversal-bearing ``SNAPPER_LOG_FILE``,
    When a subprocess resolves its logfile,
    Then it receives the safe API default rather than the configured value.
    """
    monkeypatch.setenv(log_utils.LOGFILE_ENV_VAR, configured_logfile)
    assert log_utils.resolve_subprocess_logfile() == log_utils.DEFAULT_LOGFILE


def test_resolve_subprocess_logfile_defaults_when_unset(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``resolve_subprocess_logfile`` falls back to ``DEFAULT_LOGFILE``.

    Given ``LOGFILE_ENV_VAR`` is not set (a child spawned outside the
        managed entry point, or a unit test),
    When ``resolve_subprocess_logfile`` is called,
    Then it returns ``DEFAULT_LOGFILE`` under ``data/log/snapper``.
    """
    monkeypatch.delenv(log_utils.LOGFILE_ENV_VAR, raising=False)
    assert log_utils.resolve_subprocess_logfile() == log_utils.DEFAULT_LOGFILE
    assert log_utils.DEFAULT_LOGFILE == "data/log/snapper/snapper.log"


def test_setup_logging_permission_error_warns_once_and_skips_file_sink(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Unwritable logfile emits one stderr warning and omits the file sink.

    Given: a logfile path whose append open raises ``PermissionError``,
    When: ``setup_logging`` configures logging and multiple records are emitted,
    Then: standard error receives one warning naming the path and reason,
        ``is_file_sink_ready()`` stays ``False``, and no Loguru handler
        error repeats per record.
    """
    saved_ready = log_utils._FILE_SINK_READY[0]
    log_file = tmp_path / "snapper.log"

    def _deny_log_open(file: str, mode: str = "r", encoding: str | None = None) -> TextIO:
        del file, mode, encoding
        raise PermissionError(13, "Permission denied", str(log_file))

    monkeypatch.setattr("snapper.utils.logging.open", _deny_log_open, raising=False)
    try:
        log_utils.setup_logging(
            level="INFO",
            json_logs=False,
            logfile=str(log_file),
            console_to_stderr=True,
        )
        assert log_utils.is_file_sink_ready() is False
        logger.info("first-record")
        logger.warning("second-record")
        logger.error("third-record")
        captured = capsys.readouterr()
        warning_lines = [
            line for line in captured.err.splitlines() if "Cannot open log file" in line
        ]
        assert len(warning_lines) == 1
        assert str(log_file) in warning_lines[0]
        assert "Permission denied" in warning_lines[0]
        assert "Logging error in Loguru" not in captured.err
        assert "first-record" in captured.err
        assert "third-record" in captured.err
    finally:
        logger.remove()
        log_utils._FILE_SINK_READY[0] = saved_ready


def test_setup_logging_directory_as_logfile_warns_once_without_file_sink(
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """An ``OSError`` from a real directory logfile warns once and keeps console logging.

    Given: an existing directory at the configured ``.log`` path so opening
        for append fails with ``IsADirectoryError`` regardless of UID,
    When: ``setup_logging`` runs and records are logged,
    Then: standard error contains one warning naming the path, the file
        sink is not marked ready, and subsequent log records succeed.
    """
    saved_ready = log_utils._FILE_SINK_READY[0]
    log_dir = tmp_path / "locked.log"
    log_dir.mkdir()
    try:
        log_utils.setup_logging(
            level="INFO",
            json_logs=False,
            logfile=str(log_dir),
            console_to_stderr=True,
        )
        assert log_utils.is_file_sink_ready() is False
        logger.info("console-record-1")
        logger.info("console-record-2")
        captured = capsys.readouterr()
        warning_lines = [
            line for line in captured.err.splitlines() if "Cannot open log file" in line
        ]
        assert len(warning_lines) == 1
        assert str(log_dir) in warning_lines[0]
        assert "Logging error in Loguru" not in captured.err
        assert "console-record-1" in captured.err
        assert "console-record-2" in captured.err
    finally:
        logger.remove()
        log_utils._FILE_SINK_READY[0] = saved_ready


def test_setup_logging_makedirs_oserror_warns_once_and_skips_file_sink(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Parent-directory creation errors also degrade cleanly to console logging.

    Given: ``os.makedirs`` raises ``PermissionError`` for the logfile parent,
    When: ``setup_logging`` configures logging,
    Then: standard error receives one warning naming the path and reason,
        ``is_file_sink_ready()`` stays ``False``, and console logging works.
    """
    saved_ready = log_utils._FILE_SINK_READY[0]
    log_file = tmp_path / "unwritable-parent" / "snapper.log"

    def _deny_makedirs(path: str, *, exist_ok: bool) -> None:
        del path, exist_ok
        raise PermissionError(13, "mkdir denied")

    monkeypatch.setattr("snapper.utils.logging.os.makedirs", _deny_makedirs)
    try:
        log_utils.setup_logging(
            level="INFO",
            json_logs=False,
            logfile=str(log_file),
            console_to_stderr=True,
        )
        assert log_utils.is_file_sink_ready() is False
        logger.info("after-mkdir-failure")
        captured = capsys.readouterr()
        warning_lines = [
            line for line in captured.err.splitlines() if "Cannot open log file" in line
        ]
        assert len(warning_lines) == 1
        assert str(log_file) in warning_lines[0]
        assert "mkdir denied" in warning_lines[0]
        assert "after-mkdir-failure" in captured.err
    finally:
        logger.remove()
        log_utils._FILE_SINK_READY[0] = saved_ready


def test_file_sink_warns_once_after_append_failure(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    tmp_path: Path,
) -> None:
    """Disable a failing file sink and preserve console logs.

    Given: the startup probe succeeds and the next append open raises OSError,
    When: several records are logged,
    Then: one warning is printed, the sink stops attempting appends, and
        every record still reaches the console without Loguru handler errors.
    """
    log_file = tmp_path / "snapper.log"
    open_calls = 0

    def fail_after_probe(file: str, mode: str, encoding: str) -> TextIO:
        """Allow the probe and reject later appends.

        Args:
            file: Path being opened.
            mode: File access mode.
            encoding: Text encoding.

        Returns:
            The open file for the startup probe.

        Raises:
            OSError: An append was attempted after the probe.
        """
        nonlocal open_calls
        open_calls += 1
        if open_calls > 1:
            raise OSError("append failed")
        return open(file, mode, encoding=encoding)

    monkeypatch.setattr(log_utils, "open", fail_after_probe, raising=False)
    monkeypatch.setattr(log_utils, "_FILE_SINK_READY", [False])
    monkeypatch.setattr(log_utils, "_LOGGING_SETUP_COMPLETE", [False])
    log_utils.setup_logging(logfile=str(log_file), console_to_stderr=True)
    try:
        assert log_utils.is_file_sink_ready()
        assert open_calls == 1
        assert capsys.readouterr().err == ""
        for record in ("first-record", "second-record", "third-record"):
            logger.info(record)
        err = capsys.readouterr().err
        warning = f"WARNING: Cannot open log file {log_file}: append failed; continuing without file logging"
        assert err.splitlines().count(warning) == 1
        assert "Logging error in Loguru" not in err
        assert all(record in err for record in ("first-record", "second-record", "third-record"))
        assert open_calls == 2
    finally:
        logger.remove()


def test_file_sink_probe_preserves_existing_bytes(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Probe an existing log file in append mode.

    Given: a log file containing existing bytes,
    When: logging setup probes the file,
    Then: the sink is registered and the file retains its exact content.
    """
    log_file = tmp_path / "snapper.log"
    original = b"previous log entry\r\n\xff"
    log_file.write_bytes(original)
    monkeypatch.setattr(log_utils, "_FILE_SINK_READY", [False])
    monkeypatch.setattr(log_utils, "_LOGGING_SETUP_COMPLETE", [False])
    log_utils.setup_logging(logfile=str(log_file))
    try:
        assert log_utils.is_file_sink_ready()
        assert log_file.read_bytes() == original
    finally:
        logger.remove()


def test_setup_logging_defaults_diagnose_off_and_supports_explicit_opt_in(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Disable Loguru diagnose and backtrace by default while keeping explicit opt-in working.

    Given: A mocked Loguru logger across plain text, TTY, JSON, and file sinks,
    When: setup_logging is called with default arguments and then with diagnose=True,
    Then: Default sinks force diagnose=False and backtrace=False, while explicit
        diagnose=True omits the forced override.
    """
    add_calls: list[dict[str, object]] = []

    def _record_add(_sink: object, **kwargs: object) -> int:
        add_calls.append(kwargs)
        return 1

    monkeypatch.setattr(log_utils.logger, "remove", lambda: None)
    monkeypatch.setattr(log_utils.logger, "configure", lambda **_kwargs: None)
    monkeypatch.setattr(log_utils.logger, "add", _record_add)

    log_file = tmp_path / "default.log"
    monkeypatch.setattr(sys.stdout, "isatty", lambda: False)
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=str(log_file))
    log_utils.setup_logging(level="INFO", json_logs=True, logfile=None)
    monkeypatch.setattr(sys.stdout, "isatty", lambda: True)
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=None)
    assert len(add_calls) == 4
    for kwargs in add_calls:
        assert kwargs["diagnose"] is False
        assert kwargs["backtrace"] is False

    add_calls.clear()
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=None, diagnose=True)
    assert len(add_calls) == 1
    assert "diagnose" not in add_calls[0]
    assert add_calls[0]["colorize"] is False


def test_setup_logging_exception_traceback_redacts_frame_locals_and_settings_inputs(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    """Ensure default logging hides frame-local secrets when logging a bootstrap error.

    Given: Default setup_logging writing to a logfile and a failing BootstrapSettingsLoader
        invoked inside a frame holding a local secret variable,
    When: logger.exception records the raised ValidationError,
    Then: The logfile contains the ValidationError diagnostic and contains neither
        input_value nor any secret value from .env or frame locals.
    """
    env_secret = "env-master-secret-30912"
    frame_secret = "frame-local-api-secret-88412"
    (tmp_path / ".env").write_text(
        f"MASTER_PASSWORD={env_secret}\nUNKNOWN_LOG_TEST_KEY=1\n",
        encoding="utf-8",
    )
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MASTER_PASSWORD", raising=False)
    log_file = tmp_path / "app.log"
    log_utils.setup_logging(level="INFO", json_logs=False, logfile=str(log_file))

    def _load_with_local_secret() -> None:
        local_api_secret = frame_secret
        assert local_api_secret
        BootstrapSettingsLoader()

    try:
        try:
            _load_with_local_secret()
        except Exception:
            logger.exception("bootstrap load failed")
        content = log_file.read_text(encoding="utf-8")
        assert "UNKNOWN_LOG_TEST_KEY" in content
        assert "input_value" not in content
        assert env_secret not in content
        assert frame_secret not in content
    finally:
        logger.remove()
