"""Application settings facade with two-tier configuration.

This module provides the AppSettings class which unifies configuration from
two sources:

1. **Bootstrap settings** - Environment variables and .env file (via BootstrapSettingsLoader)
   - Database connection URL
   - Master password and encryption salt
   - Server host/port configuration
   - Reverse proxy trust configuration
   - ZMQ broker endpoints

2. **Database settings** - Runtime configuration stored in DB (via SettingsService)
   - Shared service secrets such as the Polygon API key
   - Trading parameters (instruments, timeframes, risk limits)
   - Authentication settings (token expiry, CSRF configuration)

The two-tier approach allows safe storage of secrets in DB with encryption,
while keeping infrastructure config in environment variables.

Example:
    Basic usage (bootstrap only)::

        settings = get_settings()
        db_url = settings.db_url  # From env/bootstrap

    With database access::

        settings_service = await get_settings_service(db_url, ...)
        settings = get_settings_with_service(settings_service)
        polygon_key = settings.polygon_api_key  # From encrypted DB

    Wallet-scoped exchange credentials (kraken, walutomat,
    kraken_futures) do NOT live on AppSettings. They are loaded from
    the ``wallet_credentials`` table by ``CredentialResolver`` during
    per-wallet executor startup.
"""

from datetime import datetime
from decimal import Decimal
from typing import Any

from loguru import logger

from snapper.application.services.settings import SettingsService
from snapper.config.bootstrap import BootstrapSettingsLoader
from snapper.core.candle_identity import parse_candle_identity_cutover
from snapper.core.types import ExchangeEnum
from snapper.core.types import ProcessAutostartProfileEnum
from snapper.infrastructure.security.kdf import AUTH_TOKEN_SIGNING_PURPOSE
from snapper.infrastructure.security.kdf import CSRF_TOKEN_SIGNING_PURPOSE
from snapper.infrastructure.security.kdf import derive_key

__all__ = ["AppSettings"]


class AppSettings:
    """Unified application settings facade.

    Provides a single interface to access configuration from both bootstrap
    (environment) and database sources. Database settings are accessed through
    an optional SettingsService which provides caching and ZMQ synchronization.

    Attributes:
        _bootstrap: Bootstrap settings from environment variables.
        _settings_service: Optional service for database-backed settings.
    """

    def __init__(
        self,
        bootstrap_settings: BootstrapSettingsLoader,
        settings_service: SettingsService | None = None,
    ) -> None:
        """Initialize AppSettings with bootstrap and optional database access.

        Args:
            bootstrap_settings: Loader for environment-based configuration.
            settings_service: Optional service for database settings. If None,
                attempting to access database-backed settings will raise RuntimeError.
        """
        self._bootstrap = bootstrap_settings
        self._settings_service = settings_service
        self._warned_identity_cutovers: set[str] = set()

    @property
    def db_url(self) -> str:
        """Return database connection URL from bootstrap settings.

        Returns:
            Database connection URL string.
        """
        return self._bootstrap.db_url

    @property
    def master_password(self) -> str:
        """Return the encryption master password from bootstrap settings.

        Returns:
            Master password string.
        """
        return self._bootstrap.master_password

    @property
    def server_host(self) -> str:
        """Return server host address from bootstrap settings.

        Returns:
            Server host address string.
        """
        return self._bootstrap.server_host

    @property
    def server_port(self) -> int:
        """Return server port number from bootstrap settings.

        Returns:
            Server port number.
        """
        return self._bootstrap.server_port

    @property
    def server_reload(self) -> bool:
        """Return whether server auto-reload is enabled.

        Returns:
            True if auto-reload is enabled, False otherwise.
        """
        return self._bootstrap.server_reload

    @property
    def server_api_only(self) -> bool:
        """Return whether the server should skip engine autostart.

        When True the lifespan does not call ``start_all_processes()``.
        The ZMQ-WebSocket bridge still starts so the frontend receives
        live data from a separately-running engine.

        Returns:
            True if API-only mode is enabled, False otherwise.
        """
        return self._bootstrap.server_api_only

    @property
    def process_autostart_profile(self) -> ProcessAutostartProfileEnum:
        """Return the container autostart profile from bootstrap settings.

        Selects which registered processes this node autostarts so the
        market-data ingest tier can run in its own container off the
        FastAPI event loop. ``ALL`` starts everything. ``LOCAL`` keeps
        ownership of publishers, symbol updaters and delegate runners
        but leaves them for manual start. ``API`` skips publishers and
        delegates. ``FEED``, ``STRATEGY`` and ``DELEGATE`` each start
        only their respective workloads.

        Returns:
            The configured :class:`ProcessAutostartProfileEnum` member.
        """
        return self._bootstrap.process_autostart_profile

    @property
    def coordinator_label(self) -> str | None:
        """Human-readable container label for this coordinator, from its profile.

        Maps the autostart profile to the operator-facing container name shown
        wherever the raw ``coord-<id>`` slug appears in the UI (process cards'
        "managed by" notice, the overview coordinator groups): ``API`` -> "API",
        ``FEED`` -> "Feed", ``STRATEGY`` -> "Strategies", ``DELEGATE`` ->
        "Delegate". The single-container profiles ``ALL`` and ``LOCAL``
        have no distinct role, so the UI falls back to the slug.

        Returns:
            The container label, or ``None`` for a single-container profile.
        """
        match self.process_autostart_profile:
            case ProcessAutostartProfileEnum.API:
                return "API"
            case ProcessAutostartProfileEnum.FEED:
                return "Feed"
            case ProcessAutostartProfileEnum.STRATEGY:
                return "Strategies"
            case ProcessAutostartProfileEnum.DELEGATE:
                return "Delegate"
            case _:
                return None

    @property
    def server_proxy_headers(self) -> bool:
        """Return whether uvicorn should parse proxy headers.

        Returns:
            True if proxy header parsing is enabled, False otherwise.
        """
        return self._bootstrap.server_proxy_headers

    @property
    def server_forwarded_allow_ips(self) -> str:
        """Return trusted proxy source IP list for forwarded headers.

        Returns:
            Comma-separated trusted proxy IP addresses or CIDRs.
        """
        return self._bootstrap.server_forwarded_allow_ips

    @property
    def mcp_oauth_enabled(self) -> bool:
        """Return whether the OAuth authorization server is exposed.

        Returns:
            True only when OAuth routes should be published.
        """
        return self._bootstrap.mcp_oauth_enabled

    @property
    def mcp_public_resource_url(self) -> str:
        """Return the exact public MCP protected-resource URL.

        Returns:
            Canonical resource URL without a trailing slash.
        """
        return self._bootstrap.mcp_public_resource_url

    @property
    def mcp_oauth_issuer(self) -> str:
        """Return the exact MCP OAuth authorization-server issuer.

        Returns:
            Canonical issuer URL without a trailing slash.
        """
        return self._bootstrap.mcp_oauth_issuer

    @property
    def mcp_oauth_access_token_ttl_seconds(self) -> int:
        """Return the MCP OAuth access-token lifetime in seconds.

        Returns:
            Positive access-token lifetime.
        """
        return self._bootstrap.mcp_oauth_access_token_ttl_seconds

    @property
    def mcp_oauth_refresh_token_ttl_days(self) -> int:
        """Return the opaque refresh-token lifetime in days.

        Returns:
            Positive refresh-family lifetime.
        """
        return self._bootstrap.mcp_oauth_refresh_token_ttl_days

    @property
    def mcp_oauth_code_ttl_seconds(self) -> int:
        """Return the authorization-code lifetime in seconds.

        Returns:
            Positive one-time code lifetime.
        """
        return self._bootstrap.mcp_oauth_code_ttl_seconds

    @property
    def mcp_oauth_request_ttl_seconds(self) -> int:
        """Return the pending browser authorization lifetime in seconds.

        Returns:
            Positive pending-request lifetime.
        """
        return self._bootstrap.mcp_oauth_request_ttl_seconds

    @property
    def mcp_oauth_dcr_enabled(self) -> bool:
        """Return whether dynamic OAuth client registration is enabled.

        Returns:
            True only when DCR should be exposed.
        """
        return self._bootstrap.mcp_oauth_dcr_enabled

    @property
    def mcp_chatgpt_read_only(self) -> bool:
        """Return whether ChatGPT OAuth grants are constrained to reads.

        Returns:
            True when write scopes must not be granted.
        """
        return self._bootstrap.mcp_chatgpt_read_only

    @property
    def mcp_oauth_account_discovery_client_id(self) -> str:
        """Return the single registration selected to preview account tool metadata.

        Returns:
            The configured OAuth client identifier or an empty string when disabled.
        """
        return self._bootstrap.mcp_oauth_account_discovery_client_id

    @property
    def mcp_allowed_hosts(self) -> list[str]:
        """Return normalized Host values accepted by MCP transport security.

        Returns:
            Non-empty comma-separated host entries after normalization.
        """
        return [
            host.strip() for host in self._bootstrap.mcp_allowed_hosts.split(",") if host.strip()
        ]

    @property
    def zmq_broker_xsub(self) -> str:
        """Return ZMQ broker XSUB endpoint from bootstrap settings.

        Returns:
            ZMQ XSUB endpoint URL.
        """
        return self._bootstrap.zmq_broker_xsub

    @property
    def zmq_broker_xpub(self) -> str:
        """Return ZMQ broker XPUB endpoint from bootstrap settings.

        Returns:
            ZMQ XPUB endpoint URL.
        """
        return self._bootstrap.zmq_broker_xpub

    @property
    def zmq_broker_bind_xsub(self) -> str:
        """Return the interface the broker binds its XSUB socket to.

        Falls back to :attr:`zmq_broker_xsub` (the connectors' endpoint)
        when the dedicated bind endpoint is unset, preserving
        single-container behaviour where bind and connect coincide. A
        cross-container deployment sets ``ZMQ_BROKER_BIND_XSUB`` to a
        routable interface (e.g. ``tcp://0.0.0.0:7500``) because ZMQ
        bind rejects the hostname connectors use.

        Returns:
            The XSUB bind endpoint, or the connect endpoint if unset.
        """
        return self._bootstrap.zmq_broker_bind_xsub or self._bootstrap.zmq_broker_xsub

    @property
    def zmq_broker_bind_xpub(self) -> str:
        """Return the interface the broker binds its XPUB socket to.

        Falls back to :attr:`zmq_broker_xpub` when unset. See
        :attr:`zmq_broker_bind_xsub`.

        Returns:
            The XPUB bind endpoint, or the connect endpoint if unset.
        """
        return self._bootstrap.zmq_broker_bind_xpub or self._bootstrap.zmq_broker_xpub

    @property
    def zmq_broker_embedded(self) -> bool:
        """Return whether this node's launcher owns the ``zmq_broker`` process.

        True (default) keeps the broker embedded (single container /
        dev). False means a dedicated broker container runs ``snapper
        broker`` and the launcher must exclude the broker from autostart
        and ownership so no duplicate can bind locally.

        Returns:
            The embedded-broker flag from bootstrap settings.
        """
        return self._bootstrap.zmq_broker_embedded

    @property
    def strategies_embedded(self) -> bool:
        """Return whether this node's launcher owns role-STRATEGY processes.

        True (default) keeps strategies embedded (single container /
        dev). False means a dedicated ``snapper strategies-engine``
        container runs them and this node must exclude them from
        autostart, ownership, and manual starts.

        Returns:
            The embedded-strategies flag from bootstrap settings.
        """
        return self._bootstrap.strategies_embedded

    @property
    def strategy_extra_packages(self) -> str:
        """Return the comma-separated extra discovery packages.

        Process discovery imports each listed top-level package fail-soft
        so out-of-tree workloads can register their processes. The legacy
        setting name is shared by strategy and delegate packages.

        Returns:
            The raw comma-separated package list (may be empty).
        """
        return self._bootstrap.strategy_extra_packages

    @property
    def coordinator_instance_id(self) -> int:
        """Return this coordinator's zero-based instance identifier.

        Sourced from ``SNAPPER_COORDINATOR_INSTANCE_ID`` env var (or
        ``--instance-id`` CLI flag) via :class:`BootstrapSettingsLoader`.
        NOT DB-backed — per-coordinator identity cannot live in shared
        DB settings.

        Returns:
            Zero-based coordinator instance id. Default ``0``.
        """
        return self._bootstrap.coordinator_instance_id

    @property
    def coordinator_instance_count(self) -> int:
        """Return the total number of coordinator instances.

        Sourced from ``SNAPPER_COORDINATOR_INSTANCE_COUNT`` env var (or
        ``--instance-count`` CLI flag). Operators raise this and
        restart all coordinators during a full-cutover scale-up.

        Returns:
            Total coordinator instance count. Default ``1``.
        """
        return self._bootstrap.coordinator_instance_count

    @property
    def coordinator_outbox_max_scan_rows(self) -> int | None:
        """Return the outbox scan cap as parsed ``int | None``.

        The bootstrap field stores the raw env form (``str | None``)
        because pydantic-settings parses env vars as strings. This
        accessor parses it to ``int``, or returns ``None`` when the
        operator sets the sentinel ``"unbounded"`` / ``""`` / ``"none"``
        to disable the cap.

        Returns:
            Positive int scan cap, or ``None`` for unbounded scan.

        Raises:
            ValueError: If the raw value is not parseable as an int, or
                parses to a non-positive value (and is not one of the
                unbounded sentinels).
        """
        raw = self._bootstrap.coordinator_outbox_max_scan_rows
        if raw is None or raw.strip().lower() in {"", "unbounded", "none"}:
            return None
        try:
            value = int(raw)
        except ValueError as exc:
            raise ValueError(
                f"coordinator_outbox_max_scan_rows must be positive int or 'unbounded', got {raw!r}"
            ) from exc
        if value <= 0:
            raise ValueError(
                f"coordinator_outbox_max_scan_rows must be >= 1 or 'unbounded', got {value}"
            )
        return value

    @property
    def trade_command_dispatch_ttl_s(self) -> float:
        """Return the dispatch max-age TTL for trade commands.

        Gates both the outbox dispatch (stale CREATED submits expire to
        EXPIRED) and the executor submit path (stale frames reject
        before any venue call). ``<= 0`` disables both gates.

        Returns:
            TTL in seconds; values ``<= 0`` mean disabled.
        """
        return self._bootstrap.trade_command_dispatch_ttl_s

    @property
    def position_dust_notional_threshold(self) -> Decimal:
        """Return the USD notional below which a position is dust.

        Quote notionals are converted with the portfolio FX candles. A
        missing rate skips this rule. The position API also marks a
        position as dust when its lot-rounded absolute quantity is below
        the instrument's venue minimum order size. An exact zero quantity
        is not dust. A non-zero quantity that lot-rounds to zero is dust.
        The default is ``0.50`` USD.

        Returns:
            Finite, non-negative decimal threshold.
        """
        return self._bootstrap.position_dust_notional_threshold

    @property
    def plan_recovery_auto_settle_enabled(self) -> bool:
        """Return whether startup recovery automatically settles terminal-child plans.

        Default ``False`` keeps ``PlanExecutorService`` startup recovery from
        settling historical actionable rows before an operator previews and
        confirms the digest-bound CLI settlement.

        Returns:
            True when automatic startup settlement is enabled, False otherwise.
        """
        return self._bootstrap.plan_recovery_auto_settle_enabled

    @property
    def awaiting_target_stale_threshold_s(self) -> float:
        """Return max age before an awaiting_target cancel is flagged stale.

        Returns:
            Positive threshold in seconds (default 900.0 / 15 minutes).
        """
        return self._bootstrap.awaiting_target_stale_threshold_s

    @property
    def kraken_quote_funding_capture_enabled(self) -> bool:
        """Return whether the existing Kraken publishers record minute quote snapshots.

        Returns:
            True when the bootstrap configuration explicitly enables capture.
        """
        return self._bootstrap.kraken_quote_funding_capture_enabled

    @property
    def telemetry_recording_enabled(self) -> bool:
        """Return whether data-plane telemetry recording is enabled.

        When False (default), telemetry counters still increment but
        rows are not persisted to the telemetry table.

        Returns:
            True if telemetry recording is enabled, False otherwise.
        """
        return self._bootstrap.telemetry_recording_enabled

    @property
    def has_db_access(self) -> bool:
        """Check whether this settings instance has database access.

        Returns:
            True if SettingsService was initialized, False otherwise.
        """
        return self._settings_service is not None

    def _get_db_setting[T](self, key: str, default: T) -> T:
        """Retrieve a setting value from database with fallback to default.

        Args:
            key: The setting key to look up in the database.
            default: Value to return if setting is not found or is None.

        Returns:
            The setting value from database, or default if not found.

        Raises:
            RuntimeError: If SettingsService was not initialized.
        """
        if self._settings_service is None:
            raise RuntimeError(
                f"Cannot access database setting '{key}' - SettingsService not initialized. "
                f"This AppSettings instance was created without database access "
                f"(via get_settings()). "
                f"Use get_settings_with_service(service) instead, or ensure your component "
                f"has called start()/initialize() to set up database access."
            )
        result = self._settings_service.get_setting(key, default)
        return result if result is not None else default

    @property
    def polygon_api_key(self) -> str:
        """Return Polygon.io API key from database settings.

        Polygon is a shared market-data provider, not a wallet-scoped
        exchange, so the key stays in the ``settings`` table. Per-wallet
        trading credentials (kraken, walutomat, kraken_futures)
        live in ``wallet_credentials``.

        Returns:
            Polygon API key string, empty if not configured.
        """
        return self._get_db_setting("polygon_api_key", "")

    @property
    def auth_secret_key(self) -> str:
        """Return the JWT auth signing key derived from the master password.

        One-root-secret model: the key is derived on the fly via the
        single derivation site (:mod:`snapper.infrastructure.security.kdf`)
        instead of being a separately provisioned Setting — rotating
        ``MASTER_PASSWORD`` in ``.env`` rotates this key at the next
        restart (all sessions and MCP delegate tokens are invalidated;
        see the rotation runbook in ``docs/operations.md``). Legacy
        ``auth_secret_key`` rows in the settings table are ignored. The
        development-placeholder guard lives on the master password itself
        (bootstrap refuses the default in production).

        Returns:
            Deterministic 64-char hex JWT signing key.
        """
        return derive_key(self.master_password, AUTH_TOKEN_SIGNING_PURPOSE).hex()

    @property
    def csrf_secret_key(self) -> str:
        """Return the CSRF token signing key derived from the master password.

        Same one-root-secret model as :attr:`auth_secret_key`, under its
        own purpose tag so the two keys stay cryptographically
        independent. Legacy ``csrf_secret_key`` rows in the settings table
        are ignored.

        Returns:
            Deterministic 64-char hex CSRF signing key.
        """
        return derive_key(self.master_password, CSRF_TOKEN_SIGNING_PURPOSE).hex()

    @property
    def ws_token_ttl_seconds(self) -> int:
        """Return WebSocket token time-to-live in seconds.

        Returns:
            Token TTL in seconds.
        """
        return self._get_db_setting("ws_token_ttl_seconds", 900)

    @property
    def feed_egress_enabled(self) -> bool:
        """Return whether feed publishers load their VPN pool at startup.

        Defaults to off. Public Kraken and Walutomat traffic requires an
        eligible route. The standalone dev-only ``public_direct_allowed``
        setting controls permission to use the host's direct route.

        Returns:
            True when the feed should use the egress pool, else False.
        """
        raw = self._get_db_setting("feed_egress_enabled", False)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            return raw.strip().lower() in ("true", "1", "yes", "on")
        return bool(raw)

    @property
    def kraken_equities_realtime_ws_enabled(self) -> bool:
        """Return whether Kraken Equities should use the authenticated realtime WS.

        Default off: the publisher keeps using the public delayed feed unless
        this DB setting is explicitly enabled. Coerced defensively so string
        values from admin/UI writes do not accidentally enable the feed.

        Returns:
            True when the authenticated realtime feed is enabled, else False.
        """
        raw = self._get_db_setting("kraken_equities_realtime_ws_enabled", False)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            return raw.strip().lower() in ("true", "1", "yes", "on")
        return bool(raw)

    @property
    def kraken_equities_realtime_wallet_public_id(self) -> str:
        """Return the optional wallet whose Kraken Spot key mints tokens.

        The authenticated Equities feed accepts tokens minted through Kraken
        Spot ``GetWebSocketsToken``. When non-empty, this setting pins the
        wallet whose ``exchange='kraken'`` API key/secret is used for that
        mint — either directly by wallet public id, or as
        ``label:<wallet-label>`` resolved at runtime to the single matching
        live wallet (seed-file friendly: labels are stable while public ids
        are minted per database). Empty string lets the Equities client
        auto-select an active Kraken Spot ``api_key_secret`` wallet.

        Returns:
            Wallet pin string (public id or ``label:`` form), or empty
            string for auto-selection.
        """
        return self._get_db_setting("kraken_equities_realtime_wallet_public_id", "")

    @property
    def kraken_spot_api_levels(self) -> dict[str, str]:
        """Return the confirmed Kraken API level of each Spot account.

        Kraken allows an account more private requests at a higher level. A
        wallet without an entry counts as the lowest level, ``starter``.

        Returns:
            ``intermediate`` or ``pro`` by wallet public ID.
        """
        levels: object = self._get_db_setting("kraken_spot_api_levels", None)
        if not isinstance(levels, dict):
            return {}
        return {str(wallet): str(level) for wallet, level in levels.items()}

    @property
    def instruments(self) -> dict[str, list[str]]:
        """Return configured trading instruments per exchange.

        Default for every exchange is the wildcard sentinel ``["*"]``.

        For live-WS publisher exchanges (Kraken spot, Kraken Futures,
        Kraken Equities, Walutomat) each publisher's
        ``_validate_symbols`` expands the wildcard against
        ``get_available_*_symbols()`` at runtime so a fresh DB
        subscribes to the full venue universe without any operator
        configuration. Persistence is decoupled — the
        ``market_persist_*`` settings default to ``auto`` when
        missing; bundled dev seeds also use ``auto``. Deployment and
        proprietary profiles may override those rows to narrow the DB
        write path independently from the live publish path. Data still
        flows into the in-process ``MarketCacheService`` + ZMQ
        broadcast when a publisher's persist gate drops the row.

        For ``ExchangeEnum.POLYGON`` (REST-only backfill, no live WS)
        and the three Kraken historical backfill services, each
        ``_resolve_symbols`` recognises ``["*"]`` and delegates to
        ``_get_all_mapped_symbols()`` / ``get_available_*_symbols()`` —
        the same path the ``--all`` CLI flag takes. The setting
        wildcard is therefore semantically equivalent to ``--all``
        across publishers + backfill, so the per-target Makefile
        ``-all`` variants are redundant when wildcard is in settings.

        Operators that want a narrower allowlist (e.g. for a curated
        backfill / strategy universe) override this setting via the
        ``instruments`` DB row — Settings UI or
        ``POST /api/settings`` ``{"key":"instruments", "value": {...}}``.

        FCM index-futures expire quarterly; when narrowing
        ``KRAKEN_EQUITIES`` to an explicit list, operators must rotate
        the entries ~2 weeks before the maturity column in
        ``SymbolExchangeCapability`` reaches ``<= 14 days`` (see
        ``docs/operations.md`` "Kraken Equities (TradFi) market data"
        section for the rotation playbook + monitoring alert).

        Returns:
            Dictionary mapping exchange names to lists of instrument symbols.
        """
        return self._get_db_setting(
            "instruments",
            {
                ExchangeEnum.KRAKEN: ["*"],
                ExchangeEnum.KRAKEN_FUTURES: ["*"],
                ExchangeEnum.KRAKEN_EQUITIES: ["*"],
                ExchangeEnum.WALUTOMAT: ["*"],
                ExchangeEnum.POLYGON: ["*"],
            },
        )

    @property
    def paper_instruments(self) -> dict[str, list[str]]:
        """Return configured market data sources for paper replay.

        Returns:
            Dictionary mapping source exchanges to lists of instrument symbols.
        """
        return self._get_db_setting(
            "paper_instruments",
            {
                ExchangeEnum.KRAKEN: ["BTC-USD", "EUR-USD"],
                ExchangeEnum.KRAKEN_FUTURES: [],
                ExchangeEnum.WALUTOMAT: ["EUR-PLN", "USD-PLN"],
            },
        )

    @property
    def timeframes(self) -> list[str]:
        """Return configured trading timeframes.

        Returns:
            List of timeframe strings.
        """
        return self._get_db_setting("timeframes", ["1m"])

    @property
    def candle_forward_fill(self) -> bool:
        """Return whether higher-TF synthesis forward-fills empty windows.

        When ``True`` the candle aggregator's time-driven flush synthesizes a
        flat carried-close bar for windows with no 1m data (Phase 1b). Enable
        ONLY for a publisher whose instruments have a contiguous warmup corpus at
        the configured timeframe (24/7 crypto); leave OFF (the default) for
        session-based equities, where it would manufacture non-trading-day bars
        the strategy was never validated on.

        Returns:
            ``True`` to forward-fill empty higher-TF windows; ``False`` (default)
            to leave the flush inert and emit only data-backed bars.
        """
        return self._get_db_setting("candle_forward_fill", False)

    @property
    def candle_minute_completion(self) -> bool:
        """Return whether the base 1m plane is completed with flat minute bars.

        When ``True``, a publisher whose venue supports it (Kraken spot in
        ``trade_built`` mode, Kraken futures) emits a flat carried-close bar with
        ``volume = 0`` and ``trades = 0`` for every minute it OBSERVED the venue
        live and in which the instrument did not trade, so every subscribed
        instrument has a candle at every minute boundary and date-joins stop
        hunting backwards for the last bar. Emission is gated on live feed
        evidence: a minute the publisher did not witness edge to edge, a symbol
        whose trade subscription is not confirmed, and a symbol with no
        in-session close all produce NO row rather than a guessed one.

        Default ``False``. Enabling it is a roughly five- to sixfold increase in
        daily ``candles`` rows on Kraken spot, on a table with no retention
        policy, and it shifts higher-timeframe open/close for windows whose
        first or last minute was tradeless — approve both before switching it
        on. Switching it OFF takes effect at the next minute boundary; switching
        it ON wants a publisher restart so the higher-TF flush grace widens with
        it.

        Returns:
            ``True`` to emit flat bars for observed tradeless minutes; ``False``
            (default) to leave the 1m plane trade-driven and gappy.
        """
        return self._get_db_setting("candle_minute_completion", False)

    @property
    def candle_identity_window_snapshot(self) -> bool:
        """Return whether live candle identities are read once per window.

        When ``True`` (default), the Kraken spot publisher resolves the public
        id of a new candle key from one fenced read of every known
        instrument's identity at that timeframe and opening, which answers for
        two monotonic seconds, instead of one fenced lookup per key. The
        concession is up to two seconds of additional observation staleness,
        including bypassing a reconciliation wait that another process starts
        in between, so such a commit may not be adopted at publication; the
        stored row still keeps one id. ``False`` restores the per-key lookup
        for every later resolution without a restart, and cannot change ids
        already published.

        Returns:
            ``True`` to resolve from window snapshots; ``False`` to look up
            every key on its own.
        """
        return self._get_db_setting("candle_identity_window_snapshot", True)

    @property
    def candle_identity_deterministic_from(self) -> datetime | None:
        """Return the cutover from which the live spot path computes candle ids.

        Every writer gives a new candle key its deterministic id
        (:func:`~snapper.core.candle_identity.deterministic_candle_public_id`).
        From this instant on, the Kraken spot publisher answers a key whose
        opening is at or after it with that id directly, with no fence, window
        snapshot, reservation or database read. Set it only once every
        candle-writing runtime runs code that mints deterministic ids, and only
        to a later instant; moving it earlier is unsafe. Empty (default) keeps
        today's resolution for every key. A malformed value is ignored with one
        warning per distinct value, so a typo keeps today's resolution.

        Returns:
            The cutover as an aware UTC datetime, or ``None`` when unset or
            malformed.
        """
        raw = self._get_db_setting("candle_identity_deterministic_from", "")
        try:
            return parse_candle_identity_cutover(raw)
        except ValueError as error:
            text = str(raw)
            if text not in self._warned_identity_cutovers:
                self._warned_identity_cutovers.add(text)
                logger.warning(
                    "candle_identity_deterministic_from={!r} is ignored: {}", text, error
                )
            return None

    @property
    def persist_intermediate_candles(self) -> bool:
        """Return whether in-progress (non-final) native candle bars are persisted.

        Default ``False``: the native-candle finalizer persists only the FINAL
        ``complete=True`` bar per window, eliminating the intra-minute SCD2
        "temporary candle" churn. When ``True`` the in-progress ``complete=False``
        frames are also written (and SCD2-superseded by the final), restoring
        per-frame persistence for forensic use. This gates ONLY the DB write; the
        living candle is published on every frame to ZMQ regardless.

        Returns:
            ``True`` to also persist intermediate bars; ``False`` (default) to
            persist only the final bar per window.
        """
        raw = self._get_db_setting("persist_intermediate_candles", False)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            return raw.strip().lower() in ("true", "1", "yes", "on")
        return bool(raw)

    @property
    def spot_trade_built_shadow_enabled(self) -> bool:
        """Return whether Kraken Spot trade-built 1m candles write shadow rows.

        Returns:
            ``True`` to enable the shadow table A/B writer; ``False`` (default)
            to leave the live Spot publisher unchanged.
        """
        raw = self._get_db_setting("spot_trade_built_shadow_enabled", False)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            return raw.strip().lower() in ("true", "1", "yes", "on")
        return bool(raw)

    @property
    def spot_candle_source(self) -> str:
        """Return the Kraken Spot live 1m candle source selection.

        Returns:
            ``"trade_built"`` only when explicitly configured; otherwise
            ``"native"`` so default deployments keep the venue OHLC path.
        """
        raw = self._get_db_setting("spot_candle_source", "native")
        if isinstance(raw, str) and raw.strip().lower() == "trade_built":
            return "trade_built"
        return "native"

    @property
    def spot_completion_follows_consumer(self) -> bool:
        """Return whether Kraken Spot completion follows its candle consumer.

        In ``trade_built`` mode, ``True`` (default) makes the minute-completion
        sweep and the higher-timeframe seal and forward fill follow the
        completion marks that the trade-built producer puts into the candle
        queue, instead of the wall clock, so neither runs ahead of a lagging
        consumer. Live windows are then authored at the time their evidence
        became final. ``False`` restores the wall-clock sweep, the wall-clock
        flush and processing-time window authors from the next call, without
        a restart.

        Returns:
            ``True`` (default) to follow the consumer; ``False`` to follow the
            wall clock.
        """
        raw = self._get_db_setting("spot_completion_follows_consumer", True)
        if isinstance(raw, bool):
            return raw
        if isinstance(raw, str):
            return raw.strip().lower() in ("true", "1", "yes", "on")
        return bool(raw)

    @property
    def trade_built_max_consumer_lag_seconds(self) -> int:
        """Return the bound on the Kraken Spot trade-built candle consumer's lag.

        When positive, a bar or completion mark that the consumer takes more
        than this many seconds after its acquisition discards the queued
        backlog: the trade candle builder is kept, the lost minutes are
        reported, and the native catchup is asked to reconcile them. ``0``
        (default) never discards. Read live.

        Returns:
            Non-negative seconds; ``0`` disables the bound.
        """
        raw = self._get_db_setting("trade_built_max_consumer_lag_seconds", 0)
        return max(0, int(raw))

    @property
    def trade_built_finalize_grace_seconds(self) -> int:
        """Return wall-clock grace before trade-built 1m buckets finalize.

        Returns:
            Non-negative seconds to wait after a bucket's minute close before
            the trade-built candle builder emits it.
        """
        raw = self._get_db_setting("trade_built_finalize_grace_seconds", 12)
        return max(0, int(raw))

    @property
    def candle_single_source(self) -> bool:
        """Return whether ``>1m`` candle reads serve single-source from the DB.

        Candle Phase 3 slice 4 (the read-cutover). When ``True``, the
        ``/api/candles`` smart route serves ``5m/15m/30m`` from the persisted
        ``candles`` plane (``get_candles``) instead of deriving them on-read from
        the 1m cache (``derive_snaps``) — closing the dual-source hazard
        (cache-derived vs persisted-synthesized rollups can diverge). Leave OFF
        (the default) until the persisted higher-TF plane is populated and
        ``verify-candle-coverage`` passes; flipping it before then would serve an
        empty/short series. ``1m`` stays cache-served and ``1h/4h/1d`` are already
        DB-served, so this flag only affects the derived frames.

        Returns:
            ``True`` to route ``5m/15m/30m`` reads to the persisted plane;
            ``False`` (default) to keep the on-read cache derivation.
        """
        return self._get_db_setting("candle_single_source", False)

    @property
    def candle_read_gap_fill_minutes(self) -> int:
        """Return the longest run of absent 1m bars ``/api/candles`` may bridge.

        A venue publishes a 1m bar only for a minute in which something traded,
        so a thin instrument's 1m series is full of holes. The public candle
        façade bridges an interior hole with carried-close ``volume=0.0`` bars,
        which repairs both the broken chart line and — the bigger effect — the
        derived frames, since ``derive_snaps`` needs ``minutes_per_bar``
        CONSECUTIVE 1m bars and a sparse instrument therefore yields almost no
        5m/15m/30m cells at all.

        The bound is what keeps this honest. Read-side nothing distinguishes
        "the market was quiet" from "our collector was blind"; both are simply
        absent rows. Anything longer than this many minutes is left as a hole,
        mirroring the live rule that a window straddling a feed break is
        MISSING rather than flat-filled. It also keeps a session boundary
        unbridgeable: an overnight equity gap is ~1050 minutes and a weekend
        ~4300, both far above any sane value here.

        Affects ONLY the ``/api/candles`` façade. ``/api/candles/db`` and
        ``/api/candles/cache`` stay literal, and time-travel reads
        (``as_of``) are never filled.

        Returns:
            Longest bridgeable run of absent minutes; ``0`` disables gap
            filling and restores the sparse series verbatim.
        """
        return max(0, int(self._get_db_setting("candle_read_gap_fill_minutes", 60)))

    @property
    def backfill_days(self) -> int:
        """Return number of days for historical data backfill.

        Returns:
            Number of days to backfill.
        """
        return self._get_db_setting("backfill_days", 30)

    @property
    def risk_max_leverage(self) -> float:
        """Return maximum allowed trading leverage.

        Returns:
            Maximum leverage multiplier.
        """
        return self._get_db_setting("risk_max_leverage", 1.0)

    @property
    def risk_max_drawdown(self) -> float:
        """Return maximum allowed portfolio drawdown as decimal fraction.

        Returns:
            Maximum drawdown as decimal (e.g., 0.15 for 15%).
        """
        return self._get_db_setting("risk_max_drawdown", 0.15)

    @property
    def risk_r_per_trade(self) -> float:
        """Return risk per trade as decimal fraction of portfolio.

        Returns:
            Risk per trade as decimal (e.g., 0.005 for 0.5%).
        """
        return self._get_db_setting("risk_r_per_trade", 0.005)

    @property
    def log_level(self) -> str:
        """Return application logging level.

        Returns:
            Logging level string (e.g., INFO, DEBUG).
        """
        return self._get_db_setting("log_level", "INFO")

    @property
    def log_json(self) -> bool:
        """Return whether JSON logging format is enabled.

        Returns:
            True if JSON logging enabled, False otherwise.
        """
        return self._get_db_setting("log_json", False)

    @property
    def ws_reconnect_max_delay(self) -> int:
        """Return maximum WebSocket reconnection delay in seconds.

        Returns:
            Maximum reconnection delay in seconds.
        """
        return self._get_db_setting("ws_reconnect_max_delay", 10)

    @property
    def rest_retry_max_attempts(self) -> int:
        """Return maximum REST API retry attempts.

        Returns:
            Maximum number of retry attempts.
        """
        return self._get_db_setting("rest_retry_max_attempts", 5)

    @property
    def rest_retry_backoff_base(self) -> float:
        """Return REST API retry backoff base delay in seconds.

        Returns:
            Base delay in seconds for exponential backoff.
        """
        return self._get_db_setting("rest_retry_backoff_base", 0.2)

    @property
    def rest_retry_max_delay(self) -> float:
        """Return maximum REST API retry delay in seconds.

        Returns:
            Maximum retry delay in seconds.
        """
        return self._get_db_setting("rest_retry_max_delay", 2.0)

    @property
    def rest_circuit_failure_threshold(self) -> int:
        """Return circuit breaker failure threshold count.

        Returns:
            Number of failures before circuit opens.
        """
        return self._get_db_setting("rest_circuit_failure_threshold", 5)

    @property
    def rest_circuit_reset_timeout(self) -> int:
        """Return circuit breaker reset timeout in seconds.

        Returns:
            Timeout in seconds before circuit attempts reset.
        """
        return self._get_db_setting("rest_circuit_reset_timeout", 30)

    @property
    def zmq_heartbeat_interval_ms(self) -> int:
        """Return ZMQ heartbeat interval in milliseconds.

        Returns:
            Heartbeat interval in milliseconds.
        """
        return self._get_db_setting("zmq_heartbeat_interval_ms", 1000)

    @property
    def write_buffer_flush_ms(self) -> int:
        """Return flush age threshold for publisher micro-batch in milliseconds.

        Batched DB writes are flushed when the oldest item exceeds this age.
        Not hot-reloaded; publisher caches at start, requires restart to change.

        Returns:
            Flush age threshold in milliseconds.
        """
        return self._get_db_setting("write_buffer_flush_ms", 50)

    @property
    def write_buffer_candle_max_rows(self) -> int:
        """Return candle batch size trigger for publisher micro-batch.

        Returns:
            Maximum candle rows before flush is triggered.
        """
        return self._get_db_setting("write_buffer_candle_max_rows", 100)

    @property
    def write_buffer_tick_max_rows(self) -> int:
        """Return tick batch size trigger for publisher micro-batch.

        Returns:
            Maximum tick rows before flush is triggered.
        """
        return self._get_db_setting("write_buffer_tick_max_rows", 500)

    @property
    def write_buffer_trade_max_rows(self) -> int:
        """Return trade batch size trigger for publisher micro-batch.

        Returns:
            Maximum trade rows before flush is triggered.
        """
        return self._get_db_setting("write_buffer_trade_max_rows", 500)

    @property
    def auth_algorithm(self) -> str:
        """Return JWT signing algorithm.

        Returns:
            Algorithm name string (e.g., HS256).
        """
        return self._get_db_setting("auth_algorithm", "HS256")

    @property
    def auth_access_token_expire_minutes(self) -> int:
        """Return access token expiration time in minutes.

        Returns:
            Token expiration time in minutes.
        """
        return self._get_db_setting("auth_access_token_expire_minutes", 15)

    @property
    def auth_refresh_token_expire_days(self) -> int:
        """Return refresh token expiration time in days.

        Returns:
            Token expiration time in days.
        """
        return self._get_db_setting("auth_refresh_token_expire_days", 7)

    @property
    def auth_refresh_token_expire_days_extended(self) -> int:
        """Return extended refresh token expiration time in days.

        Returns:
            Extended token expiration time in days.
        """
        return self._get_db_setting("auth_refresh_token_expire_days_extended", 30)

    @property
    def csrf_token_expire_minutes(self) -> int:
        """Return CSRF token expiration time in minutes.

        Returns:
            Token expiration time in minutes.
        """
        return self._get_db_setting("csrf_token_expire_minutes", 60)

    @property
    def session_secure(self) -> bool:
        """Return whether session cookies require HTTPS.

        Returns:
            True if HTTPS required, False otherwise.
        """
        return self._get_db_setting("session_secure", False)

    @property
    def ui_origin(self) -> str:
        """Return allowed UI origin for CORS configuration.

        Returns:
            Allowed origin URL string, empty if not configured.
        """
        return self._get_db_setting("ui_origin", "")

    @property
    def session_same_site(self) -> str:
        """Return session cookie SameSite attribute value.

        Returns:
            SameSite attribute value (strict, lax, or none).
        """
        return self._get_db_setting("session_same_site", "lax")

    @property
    def session_domain(self) -> str:
        """Return session cookie domain.

        Returns:
            Cookie domain string, empty if not configured.
        """
        return self._get_db_setting("session_domain", "")

    @property
    def recon_balance_threshold(self) -> float:
        """Return the absolute threshold for balance mismatch warnings.

        Reconciliation logs a WARNING when the difference between
        exchange-reported balance and expected balance exceeds this
        value (in base currency).

        Returns:
            Threshold in base currency units. Default 1.0.
        """
        return self._get_db_setting("recon_balance_threshold", 1.0)

    def get_setting(self, key: str, default: Any = None) -> Any:
        """Retrieve a setting value from database by key.

        Args:
            key: The setting key to look up.
            default: Value to return if setting is not found.

        Returns:
            The setting value or default if not found.
        """
        return self._get_db_setting(key, default)
