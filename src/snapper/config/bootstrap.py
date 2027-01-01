"""Bootstrap settings loader from environment variables.

This module provides the BootstrapSettingsLoader class which loads
fundamental configuration required before database access is available.
These settings are loaded from environment variables and/or a .env file.

Bootstrap settings include:
    - Database connection URL
    - Master password for settings encryption
    - HTTP server configuration (host, port, reload, API-only mode)
    - Reverse proxy trust configuration (proxy headers, trusted proxy IPs)
    - Process autostart profile
    - ZMQ broker connect and bind endpoints
    - Telemetry recording toggle
    - Coordinator partitioning controls
    - Paired-execution guard and timeout controls
    - Trade-command dispatch TTL

Example:
    Load settings from environment::

        loader = BootstrapSettingsLoader()
        db_url = loader.db_url
        zmq_xpub = loader.zmq_broker_xpub

    Environment variables::

        DB_URL=postgresql+asyncpg://user:pass@host/db
        MASTER_PASSWORD=secure-password
        SERVER_HOST=0.0.0.0
        SERVER_PORT=8000
        SERVER_API_ONLY=false
        PROCESS_AUTOSTART_PROFILE=all
        SERVER_PROXY_HEADERS=true
        SERVER_FORWARDED_ALLOW_IPS=127.0.0.1
        ZMQ_BROKER_XSUB=tcp://127.0.0.1:7500
        ZMQ_BROKER_XPUB=tcp://127.0.0.1:7501
        ZMQ_BROKER_BIND_XSUB=tcp://0.0.0.0:7500
        ZMQ_BROKER_BIND_XPUB=tcp://0.0.0.0:7501
        TELEMETRY_RECORDING_ENABLED=false
        SNAPPER_COORDINATOR_INSTANCE_ID=0
        SNAPPER_COORDINATOR_INSTANCE_COUNT=1
        SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS=1000
        PAIRED_EXECUTION_GUARD_ENABLED=false
        PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S=5.0
        PAIRED_EXECUTION_FILL_TIMEOUT_S=30.0
        TRADE_COMMAND_DISPATCH_TTL_S=30.0
"""

import os
from decimal import Decimal
from typing import Any
from typing import Final
from typing import Self
from urllib.parse import urlparse

from pydantic import Field
from pydantic import field_validator
from pydantic import model_validator
from pydantic_settings import BaseSettings
from pydantic_settings import SettingsConfigDict

from snapper.config.env_contract import validate_env_file
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessAutostartProfileEnum

__all__ = ["BACKTEST_WORKER_ENV_MARKER", "BootstrapSettingsLoader", "is_managed_backtest_worker"]


DEFAULT_MASTER_PASSWORD = "snapper_default_master_password_v1"
DEFAULT_POSITION_DUST_NOTIONAL_THRESHOLD = Decimal("0.50")
DEVELOPMENT_ENVIRONMENTS = frozenset({"development", "dev", "test", "testing", "ci"})
PRODUCTION_ENVIRONMENTS = frozenset({"production", "prod", "staging"})
SUPPORTED_ENVIRONMENTS = DEVELOPMENT_ENVIRONMENTS | PRODUCTION_ENVIRONMENTS
BACKTEST_WORKER_ENV_MARKER: Final[str] = "SNAPPER_MANAGED_BACKTEST_WORKER"


def is_managed_backtest_worker() -> bool:
    """Check whether the process launcher supplied a restricted worker environment.

    Returns:
        True when the launcher marked this process as a managed backtest worker.
    """
    return os.environ.get(BACKTEST_WORKER_ENV_MARKER) == "1"


class BootstrapSettingsLoader(BaseSettings):
    """Pydantic settings loader for bootstrap configuration.

    Loads configuration from environment variables and, outside managed backtest
    workers, the .env file.
    These are infrastructure-level settings required before the application
    can connect to the database.

    Attributes:
        db_url: SQLAlchemy async database URL.
        snapper_env: Deployment environment. Development/test-like modes
            allow local defaults; production-like modes fail fast on
            placeholder secrets.
        master_password: Password for encrypting sensitive settings in DB.
        server_host: HTTP server bind address.
        server_port: HTTP server port.
        server_reload: Enable uvicorn auto-reload for development.
        server_api_only: When True, the server starts without launching
            background processes (broker, publishers, strategies, executors).
            The ZMQ-WebSocket bridge still starts so the frontend receives
            live data from a separately-running engine.  Useful for
            production deployments where the engine runs on a different
            host. Multi-uvicorn-worker deployments are supported —
            set ``SNAPPER_COORDINATOR_INSTANCE_ID`` and
            ``SNAPPER_COORDINATOR_INSTANCE_COUNT`` per worker so the
            ``ShardOwnership`` partitioning gates the AI-review
            caps_violation external WS fanout to exactly one worker per
            review row. See ``docs/architecture.md`` Deployment Modes
            for the full per-bus-topic dedup contract.
        process_autostart_profile: Selects which registered processes a
            node autostarts. ``all`` (default) starts everything; ``api``
            starts everything EXCEPT market-data publishers and delegate
            workloads (backend container); ``feed`` starts ONLY market-data
            publishers (dedicated feed container); ``delegate`` starts ONLY
            generic delegate workloads. Splits managed workloads onto their
            owning coordinators. Orthogonal to ``server_api_only`` (which
            skips ALL autostart). See
            :class:`snapper.core.types.ProcessAutostartProfileEnum`.
        server_proxy_headers: Enable parsing proxy headers in uvicorn.
        server_forwarded_allow_ips: Trusted proxy source IP list for
            forwarded headers.
        zmq_broker_xsub: ZMQ XSUB endpoint (publishers connect here).
        zmq_broker_xpub: ZMQ XPUB endpoint (subscribers connect here).
        zmq_broker_bind_xsub: Interface the broker BINDS its XSUB socket
            to. Empty (default) means bind the same endpoint connectors
            use (``zmq_broker_xsub``) — correct for single-container.
            For cross-container the broker must bind a routable
            interface (``tcp://0.0.0.0:7500``) while connectors target
            the broker host by service name (``tcp://snapper:7500``); ZMQ
            bind rejects hostnames, so the two endpoints must differ.
        zmq_broker_bind_xpub: Interface the broker BINDS its XPUB socket
            to. Empty (default) falls back to ``zmq_broker_xpub``. See
            ``zmq_broker_bind_xsub``.
        zmq_broker_embedded: When True (default), this node's process
            launcher owns the ``zmq_broker`` CORE process (single
            container / dev). Set False when a dedicated broker
            container runs ``snapper broker`` — the launcher then
            excludes the broker from autostart and ownership so no
            duplicate broker can start locally and the UI treats it as
            remotely managed.
        strategies_embedded: When True (default), this node's launcher
            owns role-STRATEGY processes (single container / dev). Set
            False when a dedicated ``snapper strategies-engine``
            container runs them — the launcher then excludes strategies
            from autostart and ownership and refuses manual local
            starts, so the same strategy can never run twice.
        strategy_extra_packages: Comma-separated extra top-level
            packages whose modules process discovery imports fail-soft so
            out-of-tree workloads can register their processes. The legacy
            environment-variable name is shared by strategy and delegate
            packages. Empty default imports nothing extra.
        kraken_quote_funding_capture_enabled: Enable minute quote and funding
            snapshots from the existing Kraken Spot and Futures publishers.
        kraken_spot_ledger_continuation_enabled: Allow a completed frozen ledger window
            to be followed by one current window within the same Spot cash capture.
        telemetry_recording_enabled: When True, data-plane messages
            (ping/pong, heartbeat, GET reads) are persisted to the
            telemetry table. Default is False (counters still increment).
        coordinator_instance_id: Zero-based identifier for this
            ``TraderCoordinator`` instance in a multi-instance
            deployment. Default ``0``. Used with
            ``coordinator_instance_count`` by
            ``snapper.core.partitioning.ShardOwnership`` to decide
            static-hash shard ownership.
        coordinator_instance_count: Total number of coordinator
            instances sharing the same DB/broker. Default ``1``
            (single-instance; every shard is owned, partitioning is a
            no-op). Operators raise this and restart all coordinators
            during a full-cutover scale-up.
        coordinator_outbox_max_scan_rows: Raw environment form of the
            cap on how many rows ``OutboxDispatcher._dispatch_batch``
            scans per poll while filtering for owned shards. Stored as
            ``str | None`` because pydantic-settings parses env vars as
            strings and the sentinel values ``""``, ``"unbounded"``,
            and ``"none"`` need to survive round-trip. The parsed
            ``int | None`` form lives on ``AppSettings``.
        paired_execution_guard_enabled: Fail-closed gate for real-money
            multi-leg strategies. Default ``False`` makes a strategy that
            emits a multi-leg signal group on a LIVE (non-paper) exchange
            refuse to publish, because paired EMISSION (Issue A) is not
            venue-execution-atomic on its own — one leg could reject or
            fill late and leave one-sided exposure. Operators flip this to
            ``True`` only once the full paired-execution guard
            (group-armed dispatch + cross-coordinator halt + compensating
            flatten) is deployed. Paper multi-leg is always allowed.
        paired_execution_assembly_timeout_s: Seconds a paired-execution
            group waits for ALL sibling legs to register a durable command
            before it is considered stalled. Each new group's
            ``assembly_deadline = created_at + this``; a group cannot arm
            after its assembly_deadline, and the guard scanner
            (``PairedExecutionGuardScanner``) breaks groups still
            assembling past it — no venue order was sent.
        paired_execution_fill_timeout_s: Seconds an armed paired-execution
            group waits for its legs to fill before the guard treats a
            laggard as a breakage. Sets ``fill_deadline = created_at + this``.
        paper_fee_bps: Fee in basis points on each simulated fill. Zero disables fees.
        paper_futures_fee_bps: The same fee for paper instruments that stand for a
            Kraken Futures contract.
        trade_command_dispatch_ttl_s: Maximum command age before outbox
            dispatch and executor order processing refuse a stale trade
            command. ``<= 0`` disables both gates.
        plan_recovery_auto_settle_enabled: Gate for automatic SCD2
            settlement of actionable single-order execution plans during
            ``PlanExecutorService`` startup recovery. Default ``False``
            keeps startup recovery from settling historical plans without
            an explicit operator preview and digest confirmation.
        awaiting_target_stale_threshold_s: Age in seconds after which
            a held ``awaiting_target`` cancel command is flagged stale
            by the periodic reconciler check and health heartbeat.
        position_dust_notional_threshold: Quote-currency notional below
            which a position is dust, as a finite non-negative decimal.
            Default ``0.50``. A position is also dust when its lot-rounded
            absolute quantity is below the venue minimum order size.
        retention_wallet_observations_enabled: Raw
            ``RETENTION_WALLET_OBSERVATIONS_ENABLED``, or ``None`` when neither
            the environment nor ``.env`` sets it.
        retention_dry_run: Raw ``RETENTION_DRY_RUN``, read here only as a veto
            on the wallet observation cleanup.
        retention_disabled: Raw ``RETENTION_DISABLED``, read here only as a veto
            on the wallet observation cleanup.
        walutomat_private_scan_receipt_dir: Directory for private Walutomat opening
            scan evidence. The empty default disables file capture.

    The three retention fields stay unparsed strings, so the retention
    resolvers decide and a malformed value cannot fail the whole loader. The
    archive policies and the scheduler still read ``RETENTION_DRY_RUN`` and
    ``RETENTION_DISABLED`` from the environment only.
    """

    model_config = SettingsConfigDict(
        env_file=None if is_managed_backtest_worker() else ".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
        hide_input_in_errors=True,
    )
    db_url: str = Field(default="sqlite+aiosqlite:///./data/snapper.db", alias="DB_URL")
    snapper_env: str = Field(default="development", alias="SNAPPER_ENV")
    master_password: str = Field(default=DEFAULT_MASTER_PASSWORD, alias="MASTER_PASSWORD")
    server_host: str = Field(default="127.0.0.1", alias="SERVER_HOST")
    server_port: int = Field(default=8000, alias="SERVER_PORT")
    server_reload: bool = Field(default=False, alias="SERVER_RELOAD")
    server_api_only: bool = Field(default=False, alias="SERVER_API_ONLY")
    process_autostart_profile: ProcessAutostartProfileEnum = Field(
        default=ProcessAutostartProfileEnum.ALL, alias="PROCESS_AUTOSTART_PROFILE"
    )
    server_proxy_headers: bool = Field(default=True, alias="SERVER_PROXY_HEADERS")
    server_forwarded_allow_ips: str = Field(default="127.0.0.1", alias="SERVER_FORWARDED_ALLOW_IPS")
    mcp_oauth_enabled: bool = Field(default=False, alias="MCP_OAUTH_ENABLED")
    mcp_public_resource_url: str = Field(
        default="http://localhost:8000/api/mcp",
        alias="MCP_PUBLIC_RESOURCE_URL",
    )
    mcp_oauth_issuer: str = Field(
        default="http://localhost:8000/api/mcp",
        alias="MCP_OAUTH_ISSUER",
    )
    mcp_oauth_access_token_ttl_seconds: int = Field(
        default=900,
        gt=0,
        alias="MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS",
    )
    mcp_oauth_refresh_token_ttl_days: int = Field(
        default=90,
        gt=0,
        alias="MCP_OAUTH_REFRESH_TOKEN_TTL_DAYS",
    )
    mcp_oauth_code_ttl_seconds: int = Field(
        default=120,
        gt=0,
        alias="MCP_OAUTH_CODE_TTL_SECONDS",
    )
    mcp_oauth_request_ttl_seconds: int = Field(
        default=300,
        gt=0,
        alias="MCP_OAUTH_REQUEST_TTL_SECONDS",
    )
    mcp_oauth_dcr_enabled: bool = Field(default=False, alias="MCP_OAUTH_DCR_ENABLED")
    mcp_chatgpt_read_only: bool = Field(default=True, alias="MCP_CHATGPT_READ_ONLY")
    mcp_oauth_account_discovery_client_id: str = Field(
        default="", alias="MCP_OAUTH_ACCOUNT_DISCOVERY_CLIENT_ID", repr=False
    )
    mcp_allowed_hosts: str = Field(default="localhost,127.0.0.1", alias="MCP_ALLOWED_HOSTS")
    zmq_broker_xsub: str = Field(default="tcp://127.0.0.1:7500", alias="ZMQ_BROKER_XSUB")
    zmq_broker_xpub: str = Field(default="tcp://127.0.0.1:7501", alias="ZMQ_BROKER_XPUB")
    zmq_broker_bind_xsub: str = Field(default="", alias="ZMQ_BROKER_BIND_XSUB")
    zmq_broker_bind_xpub: str = Field(default="", alias="ZMQ_BROKER_BIND_XPUB")
    zmq_broker_embedded: bool = Field(default=True, alias="ZMQ_BROKER_EMBEDDED")
    strategies_embedded: bool = Field(default=True, alias="STRATEGIES_EMBEDDED")
    strategy_extra_packages: str = Field(default="", alias="STRATEGY_EXTRA_PACKAGES")
    kraken_quote_funding_capture_enabled: bool = Field(
        default=False, alias="KRAKEN_QUOTE_FUNDING_CAPTURE_ENABLED"
    )
    kraken_spot_ledger_continuation_enabled: bool = Field(
        default=False, alias="KRAKEN_SPOT_LEDGER_CONTINUATION_ENABLED"
    )
    telemetry_recording_enabled: bool = Field(default=False, alias="TELEMETRY_RECORDING_ENABLED")
    coordinator_instance_id: int = Field(default=0, alias="SNAPPER_COORDINATOR_INSTANCE_ID")
    coordinator_instance_count: int = Field(default=1, alias="SNAPPER_COORDINATOR_INSTANCE_COUNT")
    coordinator_outbox_max_scan_rows: str | None = Field(
        default="1000", alias="SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS"
    )
    paired_execution_guard_enabled: bool = Field(
        default=False, alias="PAIRED_EXECUTION_GUARD_ENABLED"
    )
    paired_execution_assembly_timeout_s: float = Field(
        default=5.0,
        allow_inf_nan=False,
        alias="PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S",
    )
    paired_execution_fill_timeout_s: float = Field(
        default=30.0,
        allow_inf_nan=False,
        alias="PAIRED_EXECUTION_FILL_TIMEOUT_S",
    )
    paper_fee_bps: float = Field(default=80.0, ge=0.0, allow_inf_nan=False, alias="PAPER_FEE_BPS")
    paper_futures_fee_bps: float = Field(
        default=5.0, ge=0.0, allow_inf_nan=False, alias="PAPER_FUTURES_FEE_BPS"
    )
    trade_command_dispatch_ttl_s: float = Field(
        default=30.0,
        allow_inf_nan=False,
        alias="TRADE_COMMAND_DISPATCH_TTL_S",
    )
    """Max age of a trade command before dispatch refuses it.

    Gates BOTH the outbox fetch (stale CREATED submits expire to the
    terminal EXPIRED status, never published) and the executor's
    ``_process_order`` (stale frames reject before any venue call), so
    an outage backlog cannot fire MARKET orders priced off old signals.
    Must stay BELOW the engine's 60s in-flight timeout valve minus
    coordinator/executor clock skew (gates compare wall-clock
    ``created_at`` across hosts; NTP assumed) — past 60s the engine may
    re-emit a replacement and a late-executing stale original would
    double exposure. ``<= 0`` disables both gates.
    """
    plan_recovery_auto_settle_enabled: bool = Field(
        default=False,
        alias="PLAN_RECOVERY_AUTO_SETTLE_ENABLED",
    )
    awaiting_target_stale_threshold_s: float = Field(
        default=900.0,
        gt=0.0,
        allow_inf_nan=False,
        alias="AWAITING_TARGET_STALE_THRESHOLD_S",
    )
    retention_wallet_observations_enabled: str | None = Field(
        default=None, alias="RETENTION_WALLET_OBSERVATIONS_ENABLED"
    )
    retention_dry_run: str | None = Field(default=None, alias="RETENTION_DRY_RUN")
    retention_disabled: str | None = Field(default=None, alias="RETENTION_DISABLED")
    walutomat_private_scan_receipt_dir: str = Field(
        default="", alias="WALUTOMAT_PRIVATE_SCAN_RECEIPT_DIR"
    )
    position_dust_notional_threshold: Decimal = Field(
        default=DEFAULT_POSITION_DUST_NOTIONAL_THRESHOLD,
        alias="POSITION_DUST_NOTIONAL_THRESHOLD",
        description=(
            "USD notional below which a position is dust. Quote notionals "
            "are converted with the portfolio FX candles; a missing rate "
            "skips this rule. The quantity rule still applies when this "
            "threshold is zero. An exact zero quantity is not dust. A "
            "non-zero quantity that lot-rounds to zero is dust."
        ),
    )

    @model_validator(mode="before")
    @classmethod
    def _validate_env_contract(cls, data: Any) -> Any:
        """Validate the ``.env`` file against the shared allowlist.

        Runs before pydantic field parsing. ``extra='ignore'`` on this
        loader lets subsystem-owned keys (``RETENTION_*``,
        ``SYSTEM_METRICS_*``, ``DB_METRICS_*``) pass through without
        tripping bootstrap parsing, so the typo defence has to live
        one layer up — :mod:`env_contract` enforces the shared
        allowlist and surfaces :mod:`difflib` suggestions on typos.
        """
        if not is_managed_backtest_worker():
            validate_env_file()
        return data

    @field_validator("position_dust_notional_threshold")
    @classmethod
    def _validate_position_dust_notional_threshold(cls, value: Decimal) -> Decimal:
        """Reject a non-finite or negative dust notional threshold.

        Args:
            value: Parsed threshold in USD.

        Returns:
            The accepted threshold.

        Raises:
            ValueError: When the threshold is not a finite, non-negative decimal.
        """
        if not value.is_finite() or value < 0:
            raise ValueError(
                "POSITION_DUST_NOTIONAL_THRESHOLD must be a finite, non-negative decimal"
            )
        return value

    @field_validator("snapper_env")
    @classmethod
    def _normalize_snapper_env(cls, value: str) -> str:
        """Normalize and validate the deployment environment switch."""
        normalized = value.strip().lower()
        if normalized not in SUPPORTED_ENVIRONMENTS:
            supported = ", ".join(sorted(SUPPORTED_ENVIRONMENTS))
            raise ValueError(f"SNAPPER_ENV must be one of {supported}")
        return normalized

    @field_validator("mcp_public_resource_url", "mcp_oauth_issuer")
    @classmethod
    def _validate_mcp_oauth_url(cls, value: str) -> str:
        """Require one exact canonical HTTP(S) URL without a trailing slash."""
        try:
            parsed = urlparse(value)
        except ValueError:
            raise ValueError("MCP OAuth URLs must be absolute HTTP(S) URLs") from None
        if parsed.scheme not in {"http", "https"} or not parsed.netloc:
            raise ValueError("MCP OAuth URLs must be absolute HTTP(S) URLs")
        if parsed.query or parsed.fragment:
            raise ValueError("MCP OAuth URLs cannot contain query strings or fragments")
        if value.endswith("/"):
            raise ValueError("MCP OAuth URLs must not end with a slash")
        return value

    @model_validator(mode="after")
    def _validate_production_secret_defaults(self) -> Self:
        """Refuse bootstrap placeholder secrets in production-like modes."""
        if self.requires_explicit_secrets and self.master_password == DEFAULT_MASTER_PASSWORD:
            raise ValueError(
                "MASTER_PASSWORD must be explicitly set when SNAPPER_ENV is "
                f"{self.snapper_env!r}; refusing the development placeholder"
            )
        if self.mcp_oauth_dcr_enabled:
            raise ValueError(
                "MCP_OAUTH_DCR_ENABLED=true is unsupported: dynamic client registration "
                "is not implemented; provision the client with the operator CLI"
            )
        return self

    def venue_fee_bps(self, venue: str | None) -> float:
        """Pick the simulated fee of one venue, for paper trades and backtests.

        Args:
            venue: Exchange that the simulated fill stands for, or None if
                unknown.

        Returns:
            Fee in basis points, exactly as configured.
        """
        futures = venue == ExchangeEnum.KRAKEN_FUTURES
        return self.paper_futures_fee_bps if futures else self.paper_fee_bps

    def paper_fee_rate(self, venue: str | None) -> float:
        """Convert the paper fee of one venue from basis points.

        Args:
            venue: Exchange that the paper instrument stands for, or None if
                unknown.

        Returns:
            Fraction of filled notional charged on each paper trade.
        """
        return self.venue_fee_bps(venue) / 10_000.0

    @property
    def requires_explicit_secrets(self) -> bool:
        """Return whether this environment must reject placeholder secrets.

        Returns:
            True when placeholder secrets are refused.
        """
        return self.snapper_env not in DEVELOPMENT_ENVIRONMENTS
