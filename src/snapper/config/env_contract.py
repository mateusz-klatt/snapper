"""Shared ``.env`` contract validator across all subsystems.

:class:`snapper.config.bootstrap.BootstrapSettingsLoader` only owns a
subset of ``.env`` keys (bootstrap-tier: DB_URL, MASTER_PASSWORD,
SERVER_*, ZMQ_*, telemetry, coordinator). Other subsystems read their
own keys directly via ``os.getenv`` (e.g. ``RETENTION_*``,
``SYSTEM_METRICS_*``, ``DB_METRICS_*``).

Without a unifying check, a typo like ``MASTER_PASWORD`` would silently
fall through to the defaulted ``MASTER_PASSWORD`` — exactly the safety
``extra='forbid'`` was giving us on bootstrap fields, lost the moment
we relax it to ``extra='ignore'`` so subsystem keys don't trip the
loader.

This module reconstructs that safety net at a higher layer:

  * :data:`KNOWN_ENV_KEYS` is the union of every subsystem's contract —
    :data:`BOOTSTRAP_ENV_VARS` (mirrors :class:`BootstrapSettingsLoader`
    field aliases) plus each owning module's exported ``ENV_VARS``
    frozenset, including host-side Compose profile inputs.
  * :func:`validate_env_file` parses ``.env`` and rejects any key not
    in the allowlist, surfacing :mod:`difflib` suggestions so the
    typo is visible at startup rather than as a silent default.

Adding a new env var: register it on the owning module's ``ENV_VARS``
frozenset, or — for bootstrap-tier keys — add a field on
:class:`snapper.config.bootstrap.BootstrapSettingsLoader` AND add the
alias here on :data:`BOOTSTRAP_ENV_VARS`. The
``test_bootstrap_env_vars_match_loader`` drift test fails loudly if
they diverge.

:data:`BOOTSTRAP_ENV_VARS` is duplicated here as a literal frozenset
rather than introspected from the loader so this module can sit below
``bootstrap.py`` in the import graph — pydantic's ``BaseSettings``
runs the ``model_validator`` hook on every instantiation, which is the
chokepoint we need, and that hook lives in ``bootstrap.py`` and must
import this module.
"""

import difflib
from collections.abc import Mapping
from pathlib import Path

from dotenv.parser import Binding
from dotenv.parser import parse_stream

from snapper.application.ai_research.trigger import ENV_VARS as AI_RESEARCH_TRIGGER_ENV_VARS
from snapper.application.ai_review.maintenance import ENV_VARS as AI_REVIEW_MAINTENANCE_ENV_VARS
from snapper.application.data_quality.trade_integrity import ENV_VARS as TRADE_INTEGRITY_ENV_VARS
from snapper.application.db_stats.snapshotter import ENV_VARS as DB_STATS_ENV_VARS
from snapper.application.market_data_watchdog.watchdog import ENV_VARS as MARKET_WATCHDOG_ENV_VARS
from snapper.application.notify.portfolio_drift_recovery import (
    ENV_VARS as PORTFOLIO_DRIFT_RECOVERY_ENV_VARS,
)
from snapper.application.notify.rules.critical_system_error import (
    ENV_VARS as CRITICAL_SYSTEM_ERROR_ENV_VARS,
)
from snapper.application.portfolio.pnl_carry import ENV_VARS as PNL_CARRY_ENV_VARS
from snapper.application.portfolio.pnl_snapshotter_config import (
    ENV_VARS as PNL_SNAPSHOTTER_ENV_VARS,
)
from snapper.application.retention.policies import ENV_VARS as RETENTION_ENV_VARS
from snapper.application.system_metrics.snapshotter import ENV_VARS as SYSTEM_METRICS_ENV_VARS
from snapper.config.delegate_profile import ENV_VARS as DELEGATE_PROFILE_ENV_VARS
from snapper.core.event_loop_watchdog import ENV_VARS as EVENT_LOOP_WATCHDOG_ENV_VARS
from snapper.data.repository import ENV_VARS as DB_ENGINE_ENV_VARS
from snapper.messaging.infrastructure.tick_probe import ENV_VARS as TICK_PROBE_ENV_VARS
from snapper.messaging.infrastructure.trade_probe import ENV_VARS as TRADE_PROBE_ENV_VARS
from snapper.strategies.liveness import ENV_VARS as STRATEGIES_LIVENESS_ENV_VARS
from snapper.utils.logging import ENV_VARS as LOGGING_ENV_VARS

__all__ = [
    "BOOTSTRAP_ENV_VARS",
    "KNOWN_ENV_KEYS",
    "UnknownEnvKeyError",
    "parse_env_file",
    "validate_env_file",
    "validate_env_keys",
]

DEFAULT_ENV_FILE: str = ".env"
SUGGESTION_CUTOFF: float = 0.7

BOOTSTRAP_ENV_VARS: frozenset[str] = frozenset(
    {
        "DB_URL",
        "SNAPPER_ENV",
        "MASTER_PASSWORD",
        "SERVER_HOST",
        "SERVER_PORT",
        "SERVER_RELOAD",
        "SERVER_API_ONLY",
        "PROCESS_AUTOSTART_PROFILE",
        "SERVER_PROXY_HEADERS",
        "SERVER_FORWARDED_ALLOW_IPS",
        "MCP_OAUTH_ENABLED",
        "MCP_PUBLIC_RESOURCE_URL",
        "MCP_OAUTH_ISSUER",
        "MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS",
        "MCP_OAUTH_REFRESH_TOKEN_TTL_DAYS",
        "MCP_OAUTH_CODE_TTL_SECONDS",
        "MCP_OAUTH_REQUEST_TTL_SECONDS",
        "MCP_OAUTH_DCR_ENABLED",
        "MCP_CHATGPT_READ_ONLY",
        "MCP_OAUTH_ACCOUNT_DISCOVERY_CLIENT_ID",
        "MCP_ALLOWED_HOSTS",
        "ZMQ_BROKER_XSUB",
        "ZMQ_BROKER_XPUB",
        "ZMQ_BROKER_BIND_XSUB",
        "ZMQ_BROKER_BIND_XPUB",
        "ZMQ_BROKER_EMBEDDED",
        "STRATEGIES_EMBEDDED",
        "STRATEGY_EXTRA_PACKAGES",
        "KRAKEN_QUOTE_FUNDING_CAPTURE_ENABLED",
        "KRAKEN_SPOT_LEDGER_CONTINUATION_ENABLED",
        "TELEMETRY_RECORDING_ENABLED",
        "SNAPPER_COORDINATOR_INSTANCE_ID",
        "SNAPPER_COORDINATOR_INSTANCE_COUNT",
        "SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS",
        "PAIRED_EXECUTION_GUARD_ENABLED",
        "PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S",
        "PAIRED_EXECUTION_FILL_TIMEOUT_S",
        "PAPER_FEE_BPS",
        "PAPER_FUTURES_FEE_BPS",
        "TRADE_COMMAND_DISPATCH_TTL_S",
        "PLAN_RECOVERY_AUTO_SETTLE_ENABLED",
        "AWAITING_TARGET_STALE_THRESHOLD_S",
        "POSITION_DUST_NOTIONAL_THRESHOLD",
        "RETENTION_WALLET_OBSERVATIONS_ENABLED",
        "RETENTION_DRY_RUN",
        "RETENTION_DISABLED",
        "WALUTOMAT_PRIVATE_SCAN_RECEIPT_DIR",
    }
)
"""Aliases of every field on :class:`BootstrapSettingsLoader`.

Mirrored manually to keep this module free of a back-import. The
``test_bootstrap_env_vars_match_loader`` drift test guarantees they
stay aligned with the actual loader fields.
"""

KNOWN_ENV_KEYS: frozenset[str] = (
    BOOTSTRAP_ENV_VARS
    | AI_RESEARCH_TRIGGER_ENV_VARS
    | AI_REVIEW_MAINTENANCE_ENV_VARS
    | TRADE_INTEGRITY_ENV_VARS
    | CRITICAL_SYSTEM_ERROR_ENV_VARS
    | DELEGATE_PROFILE_ENV_VARS
    | DB_ENGINE_ENV_VARS
    | DB_STATS_ENV_VARS
    | MARKET_WATCHDOG_ENV_VARS
    | PNL_CARRY_ENV_VARS
    | PNL_SNAPSHOTTER_ENV_VARS
    | PORTFOLIO_DRIFT_RECOVERY_ENV_VARS
    | RETENTION_ENV_VARS
    | SYSTEM_METRICS_ENV_VARS
    | TICK_PROBE_ENV_VARS
    | TRADE_PROBE_ENV_VARS
    | STRATEGIES_LIVENESS_ENV_VARS
    | EVENT_LOOP_WATCHDOG_ENV_VARS
    | LOGGING_ENV_VARS
)
"""Union of every subsystem's env-var contract."""


def _format_location(lines: tuple[int, ...]) -> str:
    """Format one or more 1-based line numbers for an unknown-key diagnostic.

    Args:
        lines: Ordered 1-based line numbers where an unknown key appeared.

    Returns:
        Formatted location suffix, or an empty string when no line numbers are present.
    """
    if not lines:
        return ""
    if len(lines) == 1:
        return f" (line {lines[0]})"
    joined = ", ".join(str(line) for line in lines)
    return f" (lines {joined})"


class UnknownEnvKeyError(ValueError):
    """Raised when ``.env`` contains keys outside :data:`KNOWN_ENV_KEYS`.

    Attributes:
        unknown_keys: Offending keys, in first-seen order.
        suggestions: Mapping of ``unknown_key -> closest allowlist match``
            from :func:`difflib.get_close_matches`. Empty when no key
            scored above :data:`SUGGESTION_CUTOFF`.
        locations: Mapping of ``unknown_key -> ordered 1-based line numbers``
            recorded when auditing a ``.env`` file. Empty when called without
            line locations.
    """

    def __init__(
        self,
        unknown_keys: list[str],
        suggestions: dict[str, str],
        locations: Mapping[str, tuple[int, ...]] | None = None,
    ) -> None:
        """Build a human-readable error listing each unknown key and its location.

        Args:
            unknown_keys: Offending keys, in first-seen order.
            suggestions: ``unknown_key -> closest allowlist match`` map.
            locations: Optional mapping of ``unknown_key -> line numbers``.
        """
        self.unknown_keys: list[str] = list(unknown_keys)
        self.suggestions: dict[str, str] = dict(suggestions)
        self.locations: dict[str, tuple[int, ...]] = (
            {key: tuple(locations[key]) for key in self.unknown_keys if key in locations}
            if locations
            else {}
        )
        lines: list[str] = ["Unknown env keys in .env (not in shared allowlist):"]
        for key in self.unknown_keys:
            location = _format_location(self.locations.get(key, ()))
            hint = suggestions.get(key)
            suffix = f"  (did you mean {hint}?)" if hint else ""
            lines.append(f"  - {key}{location}{suffix}")
        lines.append(
            "Register new keys on the owning subsystem's ENV_VARS "
            "frozenset, or as a field on BootstrapSettingsLoader."
        )
        super().__init__("\n".join(lines))


def _binding_line(binding: Binding) -> int:
    """Return the 1-based line number where a dotenv assignment begins.

    ``python-dotenv`` includes preceding blank lines inside
    ``binding.original.string``, so ``binding.original.line`` can point at a
    leading blank line rather than the assignment itself.

    Args:
        binding: Parsed dotenv binding from :func:`dotenv.parser.parse_stream`.

    Returns:
        1-based line number of the first non-blank line in the binding.
    """
    raw = binding.original.string
    leading_ws = raw[: len(raw) - len(raw.lstrip())]
    return binding.original.line + leading_ws.count("\n")


def _parse_env_assignments(path: Path | str) -> list[tuple[str, int]]:
    """Parse a ``.env`` file using python-dotenv grammar and return ``(KEY, line)`` pairs.

    Skips blank lines, ``#`` comment lines, malformed lines without a valid
    assignment, lines without ``=``, and continuation lines inside quoted
    multiline values. Keys are upper-cased so matches honour pydantic's
    ``case_sensitive=False`` contract.

    Args:
        path: Path to the ``.env`` file.

    Returns:
        Ordered list of ``(upper_key, one_based_line)`` tuples. Empty when
        the file does not exist.
    """
    assignments: list[tuple[str, int]] = []
    env_path = Path(path)
    if not env_path.exists():
        return assignments
    with env_path.open("r", encoding="utf-8") as stream:
        for binding in parse_stream(stream):
            key = (binding.key or "").strip().upper()
            if binding.error or not key or binding.value is None:
                continue
            assignments.append((key, _binding_line(binding)))
    return assignments


def parse_env_file(path: Path | str) -> list[str]:
    """Parse a ``.env`` file and return its KEY names (in declaration order).

    Uses :func:`dotenv.parser.parse_stream` so quoted multiline values are
    parsed with the same dotenv grammar that :class:`BootstrapSettingsLoader`
    uses, while skipping blank lines, comments, malformed assignments, and
    lines without ``=``. Keys are upper-cased so matches honour pydantic's
    ``case_sensitive=False`` contract.

    Args:
        path: Path to the ``.env`` file.

    Returns:
        Ordered list of upper-cased env var names. Empty list when the
        file does not exist.
    """
    return [key for key, _ in _parse_env_assignments(path)]


def validate_env_keys(
    keys: list[str],
    allowed: frozenset[str] = KNOWN_ENV_KEYS,
    *,
    locations: Mapping[str, tuple[int, ...]] | None = None,
) -> None:
    """Validate a list of env var names against the allowlist.

    Args:
        keys: Env var names to validate (case is normalised by
            :func:`parse_env_file`; callers passing raw input should
            upper-case themselves).
        allowed: Allowlist of permitted keys. Defaults to
            :data:`KNOWN_ENV_KEYS`.
        locations: Optional mapping of ``key -> ordered 1-based line numbers``
            included in :class:`UnknownEnvKeyError` diagnostics.

    Raises:
        UnknownEnvKeyError: If any key falls outside ``allowed``. The
            exception lists every offender with its line location (when
            provided) and a :mod:`difflib` suggestion when a close match
            (>= :data:`SUGGESTION_CUTOFF`) exists.
    """
    unknown: list[str] = []
    seen: set[str] = set()
    for key in keys:
        if key in allowed or key in seen:
            continue
        seen.add(key)
        unknown.append(key)
    if not unknown:
        return
    allowed_list: list[str] = sorted(allowed)
    suggestions: dict[str, str] = {}
    for key in unknown:
        matches = difflib.get_close_matches(key, allowed_list, n=1, cutoff=SUGGESTION_CUTOFF)
        if matches:
            suggestions[key] = matches[0]
    raise UnknownEnvKeyError(unknown, suggestions, locations=locations)


def validate_env_file(path: Path | str = DEFAULT_ENV_FILE) -> None:
    """Validate every key in ``path`` against :data:`KNOWN_ENV_KEYS`.

    No-op when ``path`` does not exist (e.g. fresh clone before
    ``cp .env.example .env``, or containers running purely on
    process-injected env vars).

    Args:
        path: Path to the ``.env`` file to validate. Defaults to
            :data:`DEFAULT_ENV_FILE` (``.env``) — the same file pydantic
            reads via :class:`pydantic_settings.SettingsConfigDict`.

    Raises:
        UnknownEnvKeyError: If the file contains keys outside the
            shared allowlist.
    """
    assignments = _parse_env_assignments(path)
    if not assignments:
        return
    keys: list[str] = []
    lines_by_key: dict[str, list[int]] = {}
    for key, line in assignments:
        keys.append(key)
        lines_by_key.setdefault(key, []).append(line)
    locations = {key: tuple(lines) for key, lines in lines_by_key.items()}
    validate_env_keys(keys, locations=locations)
