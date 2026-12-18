"""Logging configuration with colorized output and context tracking.

This module provides centralized logging setup for the Snapper application
using Loguru with features:

- **Colorized terminal output**: Level-based colors and context-aware
  background coloring for easy visual separation of log sources.
- **Context tracking**: Per-task/process context labels via ContextVar.
- **JSON mode**: Structured JSON logging for production environments.
- **File logging**: Optional file output with rotation support.
- **uvicorn integration**: Intercepts standard library logging.

Color scheme:
    - Each log context gets a unique background color based on hash.
    - Log levels have distinct foreground colors (green=INFO, yellow=WARNING, etc.).

Example:
    Basic setup::

        from snapper.utils.logging import setup_logging, set_log_context

        setup_logging(level="DEBUG")
        set_log_context("my-process")
        logger.info("Starting process")  # Shows with context label

    JSON logging for production::

        setup_logging(level="INFO", json_logs=True)
"""

import asyncio
import colorsys
import contextvars
import json
import logging
import os
import sys
import traceback
import zlib
from collections.abc import Callable
from collections.abc import Mapping
from typing import Any
from typing import Final
from typing import Protocol
from typing import cast

from loguru import logger

from snapper.infrastructure.logging.handlers import InterceptStdLogHandler

__all__ = [
    "setup_logging",
    "set_log_context",
    "get_log_context",
    "resolve_logfile_from_environment",
    "resolve_subprocess_logfile",
    "LOGFILE_ENV_VAR",
    "DEFAULT_LOGFILE",
    "ENV_VARS",
]
_MSG_ONLY_FMT = "{message}"
_RESET = "\033[0m"
_WHITE = "\033[38;2;255;255;255m"
_ACCENT = "\033[38;2;140;140;255m"
_EXCEPTION_RED = "\033[38;2;255;90;90m"
_LEVEL_COLORS: dict[str, str] = {
    "TRACE": "\033[38;2;150;150;150m",
    "DEBUG": "\033[38;2;100;150;200m",
    "INFO": "\033[38;2;80;200;120m",
    "SUCCESS": "\033[38;2;0;255;127m",
    "WARNING": "\033[38;2;255;200;0m",
    "ERROR": "\033[38;2;255;90;90m",
    "CRITICAL": "\033[38;2;255;0;255m",
}
_CONTEXT_BG_SATURATION = 0.25
_CONTEXT_BG_LIGHTNESS = 0.13
_CONTEXT_COLOR_CACHE: dict[str, str] = {}
_log_context: contextvars.ContextVar[str] = contextvars.ContextVar("log_context", default="main")


def _get_context_bg_color(context: str) -> str:
    if context in _CONTEXT_COLOR_CACHE:
        return _CONTEXT_COLOR_CACHE[context]
    hash_val = zlib.crc32(context.encode()) & 0xFFFFFFFF
    hue = (hash_val % 360) / 360.0
    r, g, b = colorsys.hls_to_rgb(hue, _CONTEXT_BG_LIGHTNESS, _CONTEXT_BG_SATURATION)
    r_int, g_int, b_int = int(r * 255), int(g * 255), int(b * 255)
    color = f"\033[48;2;{r_int};{g_int};{b_int}m"
    _CONTEXT_COLOR_CACHE[context] = color
    return color


_CONTEXT_MAX_LEN = 16


def _truncate(text: str, max_len: int = _CONTEXT_MAX_LEN) -> str:
    if len(text) <= max_len:
        return text.ljust(max_len)
    return text[:max_len]


def _get_level_color(level: str) -> str:
    return _LEVEL_COLORS.get(level, _RESET)


def _colorize_record(record: Mapping[str, Any]) -> str:
    time_str = record["time"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    level = record["level"].name
    process = record["process"]
    context = _log_context.get()
    module = record["module"]
    function = record["function"]
    line = record["line"]
    message = record["message"]
    level_color = _get_level_color(level)
    bg = _get_context_bg_color(context)
    if level in ("WARNING", "ERROR", "CRITICAL"):
        colored_message = f"{bg}{level_color}{message}"
    else:
        colored_message = f"{bg}{_WHITE}{message}"
    result = (
        f"{bg}{level_color}{level:<8} | "
        f"{bg}{_WHITE}{_truncate(context)} | "
        f"{bg}{_ACCENT}{time_str} | "
        f"{bg}{_ACCENT}{process} | "
        f"{bg}{_ACCENT}{module}:{function}:{line} | "
        f"{colored_message}"
        f"{_RESET}\n"
    )
    if record.get("exception"):
        exception_text = record["exception"]
        if hasattr(exception_text, "type") and hasattr(exception_text, "value"):
            exc_lines = traceback.format_exception(
                exception_text.type, exception_text.value, exception_text.traceback
            )
            result += f"{_EXCEPTION_RED}{''.join(exc_lines)}{_RESET}"
    return result


def set_log_context(context: str) -> None:
    """Set the current logging context label.

    The context is stored in a ContextVar and appears in all log messages
    from the current task/thread.

    Args:
        context: Context label (e.g., 'api', 'proc:strategy-1').
    """
    _log_context.set(context)


def get_log_context() -> str:
    """Get the current logging context label.

    Returns:
        Current context string, defaults to 'main'.
    """
    return _log_context.get()


def _filter_cancelled_errors(record: Any) -> bool:
    """Filter out asyncio.CancelledError from logs.

    Args:
        record: Log record to check.

    Returns:
        False if record contains CancelledError, True otherwise.
    """
    if "exception" in record and record["exception"] is not None:
        exc_type = record["exception"].type
        if exc_type is asyncio.CancelledError:
            return False
    return True


def _configure_stdlib_logging(level: str) -> None:
    """Route standard library logging through Loguru interception.

    Args:
        level: Minimum application log level.
    """
    logging.basicConfig(
        handlers=[InterceptStdLogHandler()],
        level=logging.INFO if level == "INFO" else logging.DEBUG,
        force=True,
    )
    for log_name in logging.Logger.manager.loggerDict:
        log_obj = logging.getLogger(log_name)
        log_obj.handlers = []
        log_obj.propagate = True
    for logger_name in ("uvicorn", "uvicorn.access", "uvicorn.error"):
        uvicorn_logger = logging.getLogger(logger_name)
        uvicorn_logger.handlers = [InterceptStdLogHandler()]
        uvicorn_logger.propagate = False


def _format_message(record: Mapping[str, Any]) -> str:
    """Format a plain text loguru record.

    Args:
        record: Loguru record mapping.

    Returns:
        Plain text log line, including traceback text when present.
    """
    time_str = record["time"].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
    level_name = record["level"].name
    process = record["process"]
    context = _log_context.get()
    module = record["module"]
    function = record["function"]
    line = record["line"]
    message = record["message"]
    formatted = (
        f"{level_name:<8} | {_truncate(context)} | {time_str} | "
        f"{process} | {module}:{function}:{line} | {message}\n"
    )
    if record.get("exception"):
        exception_text = record["exception"]
        if hasattr(exception_text, "type") and hasattr(exception_text, "value"):
            exc_lines = traceback.format_exception(
                exception_text.type, exception_text.value, exception_text.traceback
            )
            formatted += "".join(exc_lines)
    return formatted


def _serialize_json_record(record: object) -> str:
    """Serialize a Loguru record to compact JSON.

    Args:
        record: Raw Loguru record object.

    Returns:
        JSON string containing the stable structured fields.
    """
    rec = cast(Mapping[str, Any], record)
    payload = {
        "ts": rec["time"].timestamp(),
        "level": rec["level"].name,
        "message": rec["message"],
        "module": rec["module"],
        "function": rec["function"],
        "line": rec["line"],
        "context": _log_context.get(),
    }
    return json.dumps(payload)


def _stderr_sink(message: object) -> None:
    """Write one Loguru-rendered message to standard error."""
    print(message, end="", file=sys.stderr)


class _LogMessage(Protocol):
    """Read-only view of the record carried by a Loguru sink message."""

    @property
    def record(self) -> Mapping[str, object]:
        """Return the message's structured record."""
        ...


def _formatted_stderr_sink(message: _LogMessage) -> None:
    """Format one Loguru record and write it to standard error."""
    print(_format_message(message.record), end="", file=sys.stderr)


def _add_plain_sink(
    sink: Callable[[_LogMessage], None],
    *,
    level: str,
    log_format: str | Callable[[object], str],
    log_filter: Callable[[Mapping[str, object]], bool],
    diagnose: bool,
) -> None:
    """Register one Loguru sink, hiding traceback locals when asked.

    True leaves ``diagnose`` and ``backtrace`` at Loguru's defaults,
    including ``LOGURU_DIAGNOSE``. False forces both off so a WireGuard
    private key in a frame local cannot reach the log.

    Args:
        sink: Destination callable.
        level: Minimum log level.
        log_format: Loguru format string or record formatter.
        log_filter: Record predicate.
        diagnose: Whether exception traces may display variable values.
    """
    if diagnose:
        logger.add(sink, level=level, format=log_format, filter=log_filter)
        return
    logger.add(
        sink,
        level=level,
        format=log_format,
        filter=log_filter,
        diagnose=False,
        backtrace=False,
    )


def _add_uncolored_sink(
    sink: Callable[[_LogMessage], None],
    *,
    level: str,
    log_format: str,
    log_filter: Callable[[Mapping[str, object]], bool],
    diagnose: bool,
) -> None:
    """Register a text sink with terminal colorization forced off.

    Args:
        sink: Destination callable.
        level: Minimum log level.
        log_format: Loguru format string.
        log_filter: Record predicate.
        diagnose: Whether exception traces may display variable values.
            False also disables backtrace.
    """
    if diagnose:
        logger.add(
            sink,
            level=level,
            format=log_format,
            filter=log_filter,
            colorize=False,
        )
        return
    logger.add(
        sink,
        level=level,
        format=log_format,
        filter=log_filter,
        colorize=False,
        diagnose=False,
        backtrace=False,
    )


def _add_json_logging(level: str, console_to_stderr: bool, *, diagnose: bool) -> None:
    """Add the JSON stdout Loguru sink.

    Args:
        level: Minimum log level.
        console_to_stderr: Whether the console sink must preserve machine stdout.
        diagnose: Whether exception traces may display variable values.
    """
    _add_plain_sink(
        _stderr_sink if console_to_stderr else lambda msg: print(msg, end=""),
        level=level,
        log_format=_serialize_json_record,
        log_filter=_filter_cancelled_errors,
        diagnose=diagnose,
    )


def _add_text_logging(level: str, console_to_stderr: bool, *, diagnose: bool) -> None:
    """Add the terminal-appropriate text Loguru sink.

    Args:
        level: Minimum log level.
        console_to_stderr: Whether the console sink must preserve machine stdout.
        diagnose: Whether exception traces may display variable values.
    """
    console = sys.stderr if console_to_stderr else sys.stdout
    if console.isatty():
        _add_uncolored_sink(
            _colorized_stderr_sink if console_to_stderr else _colorized_sink,
            level=level,
            log_format=_MSG_ONLY_FMT,
            log_filter=_filter_cancelled_errors,
            diagnose=diagnose,
        )
        return
    _add_plain_sink(
        (
            _formatted_stderr_sink
            if console_to_stderr
            else lambda msg: print(_format_message(msg.record), end="")
        ),
        level=level,
        log_format=_MSG_ONLY_FMT,
        log_filter=_filter_cancelled_errors,
        diagnose=diagnose,
    )


def _colorized_sink(message: Any) -> None:
    """Print a colorized Loguru message.

    Args:
        message: Loguru message object with a record attribute.
    """
    formatted = _colorize_record(message.record)
    print(formatted, end="")


def _colorized_stderr_sink(message: Any) -> None:
    """Print a colorized Loguru message to standard error.

    Args:
        message: Loguru message object with a record attribute.
    """
    formatted = _colorize_record(message.record)
    print(formatted, end="", file=sys.stderr)


def _add_file_logging(level: str, logfile: str, *, diagnose: bool) -> bool:
    """Add an append-only file sink when the destination is writable.

    Probes parent-directory creation and append open at setup time so an
    unwritable logfile (for example a container-owned ``data/log/...``
    file accessed by an unprivileged host CLI user) emits a single
    warning to ``sys.stderr`` and leaves file logging disabled instead
    of failing on every log record.

    Args:
        level: Minimum log level.
        logfile: Destination file path.
        diagnose: Whether exception traces may display variable values.

    Returns:
        ``True`` when the file sink was registered, ``False`` when the
        path could not be created or opened for append.
    """
    try:
        os.makedirs(os.path.dirname(logfile) or ".", exist_ok=True)
        with open(logfile, "a", encoding="utf-8"):
            pass
    except OSError as exc:
        _warn_file_logging_unavailable(logfile, exc)
        return False
    _add_plain_sink(
        _file_sink(logfile),
        level=level,
        log_format=_MSG_ONLY_FMT,
        log_filter=_filter_cancelled_errors,
        diagnose=diagnose,
    )
    return True


def _warn_file_logging_unavailable(logfile: str, error: OSError) -> None:
    """Report a file logging failure directly to standard error.

    Args:
        logfile: Destination file path.
        error: Filesystem error that prevented logging.
    """
    print(
        f"WARNING: Cannot open log file {logfile}: {error}; continuing without file logging",
        file=sys.stderr,
    )


def _file_sink(logfile: str) -> Callable[[_LogMessage], None]:
    """Build an append-only sink that disables itself after an I/O failure.

    Args:
        logfile: Destination file path.

    Returns:
        Callable sink accepted by Loguru.
    """
    disabled = False

    def sink(message: _LogMessage) -> None:
        """Append one Loguru record while the sink is enabled.

        Args:
            message: Loguru message carrying the structured record.
        """
        nonlocal disabled
        if disabled:
            return
        formatted = _format_message(message.record)
        try:
            with open(logfile, "a", encoding="utf-8") as stream:
                stream.write(formatted)
        except OSError as exc:
            disabled = True
            _warn_file_logging_unavailable(logfile, exc)

    return sink


def setup_logging(
    level: str = "INFO",
    json_logs: bool = False,
    logfile: str | None = None,
    *,
    console_to_stderr: bool = False,
    diagnose: bool = False,
) -> None:
    """Configure application-wide logging.

    Sets up Loguru with appropriate handlers based on environment:
        - TTY: Colorized output with context-aware backgrounds.
        - Non-TTY: Plain text format suitable for log aggregators.
        - JSON mode: Structured JSON for machine parsing.

    Also configures standard library logging interception for uvicorn
    and other libraries using stdlib logging.

    Aggressively replaces every stdlib logger's handlers with an
    :class:`InterceptStdLogHandler` so third-party libraries that
    transitively install :class:`rich.logging.RichHandler` (observed
    via ``python-kraken-sdk`` ``_recover_subscriptions`` consuming
    >50% of GIL time rendering ``rich.table`` / ``rich.text`` per log
    line) cannot route logs through their own formatters. Without
    this every kraken WS subscription ack would format through rich,
    blocking the publisher consumer for milliseconds at a time.

    Args:
        level: Minimum log level ('DEBUG', 'INFO', 'WARNING', etc.).
        json_logs: If True, output JSON instead of formatted text.
        logfile: Optional file path for additional file logging.
        console_to_stderr: Preserve stdout for a machine-readable command by
            routing its console logs to stderr. File logging is unchanged.
        diagnose: Whether exception traces may display variable values.
            Defaults to False so frame-local secrets (passwords, DB URLs,
            exchange keys, OAuth secrets, WireGuard keys) cannot reach
            application or subprocess logs. True leaves Loguru's own
            defaults, including ``LOGURU_DIAGNOSE``, in place.
    """
    _LOGGING_SETUP_COMPLETE[0] = False
    _FILE_SINK_READY[0] = False
    _configure_stdlib_logging(level)
    logger.remove()
    logger.configure(extra={"context": "main"})
    if json_logs:
        _add_json_logging(level, console_to_stderr, diagnose=diagnose)
    else:
        _add_text_logging(level, console_to_stderr, diagnose=diagnose)
    if logfile:
        _FILE_SINK_READY[0] = _add_file_logging(level, logfile, diagnose=diagnose)
    _LOGGING_SETUP_COMPLETE[0] = True


LOGFILE_ENV_VAR = "SNAPPER_LOG_FILE"
DEFAULT_LOGFILE = "data/log/snapper/snapper.log"
_LOGFILE_PATH_MAX_LENGTH = 4096
ENV_VARS: Final[frozenset[str]] = frozenset({LOGFILE_ENV_VAR})
"""Subsystem env-var allowlist consumed by :mod:`snapper.config.env_contract`.

Without this frozenset, placing ``SNAPPER_LOG_FILE`` into ``.env`` trips
the bootstrap-time ``UnknownEnvKeyError`` because the validator only
recognises keys it has been told about.
"""


def _is_valid_logfile_path(logfile: str) -> bool:
    """Return whether a configured logfile has a safe filesystem shape.

    Args:
        logfile: Relative or absolute path supplied through the environment.

    Returns:
        True for a printable ``.log`` file path without traversal segments.
    """
    if (
        not logfile
        or len(logfile) > _LOGFILE_PATH_MAX_LENGTH
        or logfile != logfile.strip()
        or not logfile.isprintable()
    ):
        return False
    normalized = logfile.replace("\\", "/")
    parts = normalized.split("/")
    if "://" in normalized or normalized.endswith("/") or "." in parts or ".." in parts:
        return False
    filename = parts[-1]
    return filename != ".log" and filename.endswith(".log")


def resolve_logfile_from_environment(default_logfile: str) -> str:
    """Prefer a validated explicit logfile over a command default.

    Args:
        default_logfile: Command-specific fallback used when the environment
            variable is absent or invalid.

    Returns:
        The validated :data:`LOGFILE_ENV_VAR` value when explicitly supplied,
        otherwise ``default_logfile``.
    """
    configured_logfile = os.environ.get(LOGFILE_ENV_VAR)
    if configured_logfile is not None and _is_valid_logfile_path(configured_logfile):
        return configured_logfile
    return default_logfile


def resolve_subprocess_logfile() -> str:
    """Return the logfile a spawned subprocess should append to.

    A managed subprocess (``python -m snapper.server.process_runner``)
    cannot derive its container from ``sys.argv`` the way the package
    entry point does, so the container entry point exports its resolved
    logfile in :data:`LOGFILE_ENV_VAR` and every child inherits it
    through the process environment. This keeps a feed-container
    publisher writing to ``data/log/snapper-feed/snapper-feed.log``
    (its parent's file) instead of the API container's
    ``data/log/snapper/snapper.log``, so each
    container — and its children — own a single dedicated log file.
    Falls back to :data:`DEFAULT_LOGFILE` when the variable is unset
    (e.g. a child spawned outside the managed entry point, or a test).

    Returns:
        The logfile path the current subprocess should write to.
    """
    return resolve_logfile_from_environment(DEFAULT_LOGFILE)


_FILE_SINK_READY: list[bool] = [False]
"""Track whether the current configuration registered a file sink."""

_LOGGING_SETUP_COMPLETE: list[bool] = [False]
"""Track whether the current logging setup has finished."""


def is_file_sink_ready() -> bool:
    """Report whether the current logging configuration registered a file sink.

    Returns:
        True if the startup probe passed and the sink was registered.
        False before registration, when no logfile was requested, or
        when the probe failed.
    """
    return _FILE_SINK_READY[0]


def is_logging_setup_complete() -> bool:
    """Report whether the application logging handlers have been configured.

    Returns:
        True after setup finishes, including console-only configurations.
    """
    return _LOGGING_SETUP_COMPLETE[0]
