# Configuration

Snapper's configuration system is based on two layers: environment variables
(bootstrap) and database settings.

## Environment Variables

Settings loaded from `.env` file or environment variables.

### Database

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `DB_URL` | `sqlite+aiosqlite:///./data/snapper.db` | SQLAlchemy connection URL |

Database URL examples:

```bash
# SQLite (development default)
DB_URL=sqlite+aiosqlite:///./data/snapper.db

# PostgreSQL (production)
DB_URL=postgresql+asyncpg://user:password@localhost:5432/snapper
```

### Encryption

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SNAPPER_ENV` | `development` | Deployment environment: `development`, `dev`, `test`, `testing`, and `ci` allow local placeholders; `production`, `prod`, and `staging` refuse placeholder secrets at startup/runtime. Any other value fails startup; matching is case-insensitive |
| `MASTER_PASSWORD` | `snapper_default_master_password_v1` | Password for encrypting settings in database (salt derived automatically) |

**Important**: Set `SNAPPER_ENV=production` and change the default
`MASTER_PASSWORD` in production. It is the ONLY secret you provision:
every internal key (settings encryption, JWT auth signing, CSRF token
signing, control-plane command signing) is derived from it with a
distinct purpose tag (`src/snapper/infrastructure/security/kdf.py`), so
production-like modes fail fast only when `MASTER_PASSWORD` still uses
the development placeholder. Changing `MASTER_PASSWORD` rotates every
derived key at the next restart — see the rotation runbook in
`docs/operations.md`.

### HTTP Server

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SERVER_HOST` | `127.0.0.1` | Listen address |
| `SERVER_PORT` | `8000` | Server port |
| `SERVER_RELOAD` | `false` | Auto-reload for development |
| `SERVER_PROXY_HEADERS` | `true` | Enable proxy header parsing in uvicorn |
| `SERVER_FORWARDED_ALLOW_IPS` | `127.0.0.1` | Trusted proxy IPs/CIDRs for forwarded headers |
| `SERVER_API_ONLY` | `false` | Skip process autostart; serve API + WS bridge only (separate-engine boots). Multi-worker uvicorn (multiple FastAPI processes sharing a broker) is supported — see `docs/architecture.md` Deployment Modes for the AI-review fanout dedup contract under N>1. Set `SNAPPER_COORDINATOR_INSTANCE_ID` + `SNAPPER_COORDINATOR_INSTANCE_COUNT` per worker to enable the shared partitioning. |
| `PROCESS_AUTOSTART_PROFILE` | `all` | `all` starts every enabled process. `local` keeps manual controls local and skips automatic market publishers, symbol updates and delegate runners. `api` excludes market publishers and delegate workloads. `feed`, `strategy` and `delegate` select their respective workloads. `STRATEGIES_EMBEDDED` separately controls strategy ownership. |
| `TELEMETRY_RECORDING_ENABLED` | `false` | Record pings, heartbeats, and GET reads to `telemetry` table. High volume — enable for debugging only |

The `Default` column reflects the Pydantic defaults on
`BootstrapSettingsLoader` (`src/snapper/config/bootstrap.py`) for
the server / encryption / ZMQ / coordinator / trade-safety rows. The
observability rows further down (`SYSTEM_METRICS_*`, `RETENTION_*`
except `RETENTION_WALLET_OBSERVATIONS_ENABLED`, `DB_METRICS_*`, `DB_POOL_*`, `TRADE_INTEGRITY_*`,
`SNAPPER_*_PROBE`), `SNAPPER_LOG_FILE`, and the notify-sidecar
`PORTFOLIO_DRIFT_RECOVERY_INTERVAL_SECONDS` row are NOT loaded
through that class.
`application/system_metrics/snapshotter.py` and
`application/db_stats/snapshotter.py` read their env vars directly
via `os.environ`. The trade-integrity watchdog reads
`TRADE_INTEGRITY_MONITOR_INTERVAL_SECONDS` directly in
`application/data_quality/trade_integrity.py`. The retention env vars
are read in two places:
`application/retention/scheduler.py` (`RETENTION_INTERVAL_SECONDS`,
`RETENTION_DISABLED`, `RETENTION_OUTPUT_DIR`) and
`application/retention/service.py` (`RETENTION_DRY_RUN`), with
fallback resolvers defined in `application/retention/policies.py`.
The defaults shown for those rows reflect the per-module fallbacks.
`RETENTION_WALLET_OBSERVATIONS_ENABLED` is the exception: the retention service
reads it through `BootstrapSettingsLoader` once per tick, so it applies from the
environment or, when the environment does not set it, from `.env`. For that
decision only, the same snapshot also reads `RETENTION_DRY_RUN` and
`RETENTION_DISABLED` as vetoes.

The repo-root `.env.example` intentionally ships with Docker-friendly
overrides for two server values: `SERVER_HOST=0.0.0.0` (so the dev
server binds inside containers) and
`SERVER_FORWARDED_ALLOW_IPS=127.0.0.1,172.17.0.1` (so requests
forwarded by the default Docker bridge are accepted). Caveat: the
`make run-server` / `make dev-backend` targets in the Makefile
pass `--host 0.0.0.0` on the command line, which wins over the
`.env` value via Typer's `host or s.server_host` resolution — so
editing `.env` only changes `SERVER_HOST` for direct
`snapper server` invocations (no `--host` flag).
`SERVER_FORWARDED_ALLOW_IPS` is honored on every server-start path
because no CLI flag overrides it; `make migrate-dev` does not bind
either value.

### ZeroMQ

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `ZMQ_BROKER_XSUB` | `tcp://127.0.0.1:7500` | XSUB endpoint (publishers connect here) |
| `ZMQ_BROKER_XPUB` | `tcp://127.0.0.1:7501` | XPUB endpoint (subscribers connect here) |
| `ZMQ_BROKER_BIND_XSUB` | empty | Optional broker bind endpoint for XSUB. Empty means bind `ZMQ_BROKER_XSUB`; cross-container deployments set this to `tcp://0.0.0.0:7500`. |
| `ZMQ_BROKER_BIND_XPUB` | empty | Optional broker bind endpoint for XPUB. Empty means bind `ZMQ_BROKER_XPUB`; cross-container deployments set this to `tcp://0.0.0.0:7501`. |
| `ZMQ_BROKER_EMBEDDED` | `true` | When `false`, this node's launcher excludes the `zmq_broker` CORE process (a dedicated `snapper-broker` container owns the bus); the dashboard shows the broker as remotely managed. |
| `STRATEGIES_EMBEDDED` | `true` | When `false`, this node's launcher excludes role-STRATEGY processes and refuses manual local starts (a dedicated `snapper-strategies` container owns them). |
| `STRATEGY_EXTRA_PACKAGES` | empty | Comma-separated extra top-level packages process discovery imports (fail-soft) so out-of-tree strategies (e.g. a mounted proprietary tree on `PYTHONPATH`) register their processes. |
| `STRATEGIES_LIVENESS_FILE` | `/run/snapper/strategies-liveness.json` | Atomic JSON heartbeat file updated on every `strategies-engine` summary tick and checked by the `snapper-strategies` Docker healthcheck (status visibility only; the healthcheck does not auto-restart or page on its own). |
| `STRATEGIES_LIVENESS_MAX_AGE_SECONDS` | `60` | Maximum allowed age (seconds, floor `30`) of the `strategies-engine` liveness tick before the container healthcheck exits `1`. |
| `STRATEGY_STALL_TIMEOUT_SECONDS` | `300` | Maximum silence (seconds, floor `60`, `0` disables) on a live market-subscribed strategy's ZMQ subscriber loop before it closes and reconnects an empty subscriber socket in place and before the healthcheck flags live-strategy silence. |
| `EVENT_LOOP_WATCHDOG_SECONDS` | `120` | How long (seconds, floor `60`, `0` disables) the event loop of a service may stand still before its process writes the stack of every thread to stderr and exits with code `1`. See [Frozen event loop](operations.md#frozen-event-loop). |

Bind endpoints exist because ZMQ `bind()` requires a local interface
while cross-container clients connect through the Docker service name.
In the compose split, the dedicated `snapper-broker` container binds
`0.0.0.0` (via explicit CLI flags) and the backend, `snapper-feed`, and
`snapper-egress` all connect to `tcp://snapper-broker:7500/7501`; the
backend additionally sets `ZMQ_BROKER_EMBEDDED=false` so its launcher
does not start a duplicate embedded broker.

### Database Engine Pool

These optional variables are read directly by the repository engine
factory and only affect PostgreSQL engines.

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `DB_POOL_SIZE` | SQLAlchemy default | Per-process pool size. |
| `DB_MAX_OVERFLOW` | SQLAlchemy default | Per-process overflow connections. |
| `DB_CONNECT_TIMEOUT_S` | asyncpg default | Optional PostgreSQL connection-establishment timeout in seconds (does not cancel running queries or commits). |

Set them on the dedicated feed container when publisher subprocesses
would otherwise multiply the default pool toward PostgreSQL
`max_connections`.

### Coordinator Sharding

The trade runtime supports horizontal sharding via these variables.
With `SNAPPER_COORDINATOR_INSTANCE_COUNT > 1` each instance owns a
partition of the active wallets / outbox rows, enabling multi-worker
uvicorn deployments and parallel `trade-zmq` instances.
Multi-instance coordinator deployments require PostgreSQL; startup
fails fast on SQLite when `SNAPPER_COORDINATOR_INSTANCE_COUNT > 1`
because SQLite does not enforce `SELECT ... FOR UPDATE` row claims.
Process-registry DB sync at server startup runs only on instance `0`
(or when the count is `1`); other instances skip it with a log line so
concurrent workers do not race on the registry setting rows.

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SNAPPER_COORDINATOR_INSTANCE_ID` | `0` | Zero-based shard index for this instance |
| `SNAPPER_COORDINATOR_INSTANCE_COUNT` | `1` | Total number of instances in the cluster |
| `SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS` | `1000` | Per-tick upper bound on outbox rows scanned by this shard; set to `unbounded`, `none`, or an empty value to disable the cap. Positive integers are accepted. |

### Paper trading fees

The fee depends on the venue that a paper instrument takes its prices
from:

| Setting | Applies to | Default per side |
|---|---|---|
| `PAPER_FUTURES_FEE_BPS` | Kraken Futures | 5 basis points (0.05%) |
| `PAPER_FEE_BPS` | everything else | 80 basis points (0.80%) |

The trader reads both to size paper orders, and the paper executor reads
them to charge fees on fills. After changing one in `.env`, restart both
services together. If you restart only one, the fee used for sizing can
differ from the fee charged on fills.

A backtest that names no commission uses the same settings. The API server
and `snapper backtest-run` look the rate up once, when the run is created,
and store it with the run. So restart the API server as well after a change.
A backtest accepts at most 500 basis points. If the setting is higher, every
new run has to name its own commission.

Set a rate to `0` for fee-free fills. The rates must be finite and
non-negative. Changing them leaves earlier trades and live orders
unchanged.

The simulator charges the same rate on market and limit orders because
it cannot tell whether a limit order rested on the book. Each fill costs
`filled quantity × fill price × rate / 10,000` in the quote currency. For
example, buying and selling the same amount of BTC for 1,000 EUR each way
costs 8 EUR per fill at 80 basis points. Cash and net P&L both fall by
16 EUR.

The venue is the `source_exchange` of the paper instrument. The strategy's
first stored signal creates the instrument, or the trader if it is faster.
Both record Kraken Spot if Kraken Spot lists the symbol, and otherwise the
only live venue that does. If several other venues list it, or none, they
record nothing and log a warning. Such an instrument pays `PAPER_FEE_BPS`
and has no market value in the P&L. A paper instrument that exists already
is never changed.

Derivative fees follow the same paper cash model as order sizing and
portfolio accounting. Paper trading values both linear and inverse
contracts at quantity times price, with a multiplier of one. It does
not use the venue's contract notional or simulate margin, settlement or
the funding payments of perpetuals.

Snapper looks up the quote currency by native symbol, then by registered
alias. This works for tickers such as `AAPL` and contracts such as
`MNQH7-CME`, where `CME` names the venue. A shared alias such as `EURPLN`
can supply the quote when the matching venues agree. If the catalog is
unavailable or has no quote, Snapper accepts a recognized currency in the
second half of a simple pair such as `EUR-PLN` or `BTC/USD`. If quotes
conflict or the currency remains unknown, the order fills without a fee.
The paper client logs one warning per symbol and retries on later fills.
It also warns on the first failed lookup of each catalog outage. Further
failures log at debug level until a lookup succeeds.

### Trade Runtime Safety

These bootstrap variables gate stale trade dispatch and live multi-leg
execution safety.

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `TRADE_COMMAND_DISPATCH_TTL_S` | `30.0` | Max age, in seconds, for trade commands. Stale `CREATED` submits expire only without submit evidence, including a Kraken wallet send claim; executor stale-frame handling verifies venue state before any order placement; the executor's reconciliation sweep auto-rejects an unresolved `DISPATCHED` command on verified venue absence only after `max(120 s, 2 × TTL)`. Values `<= 0` disable the cap and the absence auto-reject. A Kraken order whose send was never claimed needs no venue answer: the executor ends it when a stale frame arrives, and otherwise `max(120 s, 2 × TTL)` after dispatch, at any age and with the cap disabled. Keep this below the engine's 60 s in-flight valve. |
| `PAIRED_EXECUTION_GUARD_ENABLED` | `false` | Fail-closed live multi-leg strategy gate. With the default, live exchanges refuse multi-leg groups while paper multi-leg remains allowed. Enable only after the paired-execution guard is deployed. |
| `PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S` | `5.0` | Seconds a paired-execution group waits for all sibling legs to register durable commands before the guard can break the group. |
| `PAIRED_EXECUTION_FILL_TIMEOUT_S` | `30.0` | Seconds an armed paired-execution group waits for fills before the guard treats a lagging leg as breakage and compensates. |
| `POSITION_DUST_NOTIONAL_THRESHOLD` | `0.50` | USD notional below which a position is dust. Spot notionals are the lot-rounded absolute quantity times the quote price. Kraken futures use the contract multiplier and payoff. The quote amount is converted with the portfolio FX candles. A missing rate, or a derivative whose contract value is unknown, skips this rule. A position is also dust when a non-zero quantity lot-rounds to zero, or when the lot-rounded quantity is below the venue minimum order size. An exact zero quantity is not dust. Zero disables only the notional rule. |

### Observability Pipeline

These variables tune the always-on background pipelines that emit
system-metrics snapshots, run retention archive+purge sweeps, and
sample DB stats. See [observability.md](observability.md) for the
underlying snapshots and the retention window math.

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SYSTEM_METRICS_INTERVAL_SECONDS` | `5` | Cadence for the in-process system-metrics snapshotter |
| `SYSTEM_METRICS_HISTORY_CAP` | `17280` | Maximum number of snapshots retained in memory (≈ 24 h at 5 s cadence) |
| `SYSTEM_METRICS_DISK_FREE_WARN_BYTES` | `21474836480` | Free-byte warning threshold for the sampled data partition |
| `SYSTEM_METRICS_DISK_FREE_CRIT_BYTES` | `10737418240` | Free-byte critical threshold for the sampled data partition |
| `SYSTEM_METRICS_DISK_MOUNT_PATH` | `/` | Mount path sampled for disk-pressure REST metrics and host/disk heartbeats |
| `RETENTION_INTERVAL_SECONDS` | `3600` | Cadence for the retention archive and purge tick, including wallet observation cleanup |
| `RETENTION_DISABLED` | `false` | Disable the retention loop entirely (still allow on-demand archive via CLI) |
| `RETENTION_DRY_RUN` | `false` | Export CSV archives and skip all retention deletions, including wallet observation cleanup |
| `RETENTION_WALLET_OBSERVATIONS_ENABLED` | unset (off) | Opt in to the live wallet observation cleanup; only `true` (any case) enables it |
| `RETENTION_OUTPUT_DIR` | `data` | Base directory for archive CSV writes (matches the CLI `--output-dir` default) |
| `DB_METRICS_INTERVAL_SECONDS` | `60` | Cadence for the per-table SCD2 row-count sampler |
| `DB_METRICS_DISABLED` | `false` | Disable the DB stats sampler |
| `AI_RESEARCH_TRIGGER_INTERVAL_SECONDS` | `1800` | Periodic latest-wins AI-research round cadence (floor 60) |
| `AI_REVIEW_MAINTENANCE_INTERVAL_SECONDS` | `60` | Cadence for expired-review reaping and offline-delegate fanout (floor 60) |
| `MARKET_DATA_WATCHDOG_DISABLED` | `false` | Park the silent-exchange market-data watchdog entirely |
| `MARKET_DATA_WATCHDOG_INTERVAL_SECONDS` | `60` | Poll cadence for the per-exchange candle-freshness check (floor 5) |
| `MARKET_DATA_WATCHDOG_THRESHOLD_SECONDS` | `600` | Whole-exchange silence threshold before the `critical_system_error` alert path fires (floor 120) |
| `MARKET_DATA_WATCHDOG_EXCHANGE_THRESHOLDS` | unset | Per-exchange overrides as `exchange=seconds` CSV; `0` disables one exchange (e.g. `walutomat=1200,kraken_equities=900`) |
| `MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS` | `180` | Delay of a feed's trade-built candles over which the feed counts as late (floor 120; see [late candles](observability.md#late-candles-of-a-feed-that-still-moves)) |
| `MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS` | `120` | How long a feed must be late without a break before the `critical_system_error` alert path fires (floor 60) |
| `TRADE_INTEGRITY_MONITOR_INTERVAL_SECONDS` | `60` | Coordinator-0 M1/M2 cadence, clamped to 30–60 seconds; page limits adapt independently after timeouts within bounds fixed in code (see [trade-integrity monitors](observability.md#trade-integrity-monitors)) |
| `PORTFOLIO_DRIFT_RECOVERY_INTERVAL_SECONDS` | `60` | Notify-sidecar cadence for scanning current open drift episodes whose owning users lack the lifetime `drift.<episode_public_id>` page; malformed or non-positive values use the default |
| `EXIT_UNSETTLED_REMINDER_SECONDS` | `900` | Spacing between `critical_system_error` pages while a strategy heartbeat reports `degraded_code: exit_unsettled`; malformed, non-positive or over-24 h values use the default |
| `SNAPPER_TICK_PROBE` | unset | Enable per-stage tick hot-path histograms in publisher logs when truthy (`1`, `true`, `yes`) |
| `SNAPPER_TRADE_PROBE` | unset | Enable per-stage trade hot-path histograms in publisher logs when truthy (`1`, `true`, `yes`) |

The two probe variables flush one log line roughly every 10 seconds
with per-stage `count`, `rate`, `p50`, `p95`, `p99`, and `max`.
Leave them unset outside targeted throughput investigations.

### Logging

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `SNAPPER_LOG_FILE` | `data/log/<service>/<service>.log` | Optional `.log` file path override read from the process environment at CLI/subprocess startup (`src/snapper/utils/logging.py`). Unset selects the per-service path (such as `data/log/snapper/snapper.log`). Host-side CLI runs against container-owned `data/log/` directories can point this at a writable path such as `/tmp/snapper.log`. Invalid or traversal-bearing values fall back to the per-service default. If the resolved path cannot be created or opened for append, Snapper logs one warning to `stderr` and continues with console logging only. |

### Indicators

| Variable | Default | Description |
| -------- | ------- | ----------- |
| `USE_TALIB` | `true` | Selects the indicator backend in `src/snapper/indicators/ta_lib_adapter.py` (read directly via `os.getenv` at module import). Values `true`/`1`/`yes` (case-insensitive) use the TA-Lib C library; any other value — or a failed TA-Lib import — falls back to the pure-Python RSI/MACD implementations. Not part of the `.env` allowlist (`KNOWN_ENV_KEYS` in `config/env_contract.py`), so set it as a process environment variable only — adding it to `.env` fails startup validation with `UnknownEnvKeyError`. |

## Database Settings

Sensitive data is stored encrypted in the `settings` table. Wallet-scoped
exchange credentials (api keys, secrets, PEM material) live in a separate
`wallet_credentials` table — see [Wallet Credentials](#wallet-credentials)
below. Shared market-data provider keys stay in `settings`.

### Market Data API Keys

| Key | Description |
| --- | ----------- |
| `polygon_api_key` | Polygon.io API key (shared market data — not wallet-scoped) |

### Push Notifications

The notification sidecar reads its APNs credentials and the push-beta
rollout gate from the `settings` table:

| Key | Description |
| --- | ----------- |
| `apns_team_id` | Apple Developer team ID |
| `apns_key_id` | APNs auth key ID |
| `apns_bundle_id` | iOS app bundle identifier (reverse-DNS form) |
| `apns_topic` | APNs topic — normally identical to `apns_bundle_id` for alert pushes |
| `apns_environment` | `sandbox`, `production`, or `sandbox_and_production`; the latter runs both APNs clients and routes by each device's registered environment |
| `apns_private_key_p8_base64` | APNs auth key (`.p8` PKCS#8 PEM) encoded as base64 so it round-trips through the TOML seed |
| `push_beta_config` | JSON `{"enabled": bool, "user_public_ids": [...]}` rollout gate (category `notifications`). Disabled by default — every user receives pushes; when enabled, only allowlisted users do. An absent or malformed value falls back to the disabled default so a misedit can never silence pushes. Managed via [Manage Push-Beta Gate](#manage-push-beta-gate) |

All six `apns_*` keys are required when APNs is enabled at sidecar
startup (the default): `load_apns_config` fails loud at startup with the full list
of missing keys rather than producing cryptic APNs errors at
first-send time. They are seeded under category `apns` via the
proprietary seed profile (`proprietary/data/seed/{dev,prod}.toml`).

Android delivery reads one encrypted JSON setting, `android_push_credentials`
in category `fcm`. The API and notification service read the same active row
on startup. The general settings API and process cache exclude the sender key.
An absent setting leaves APNs enabled and Android delivery off. Use an explicit
`apns_enabled: false` for FCM-only startup. The shared push-beta gate still applies.

Use `snapper android-push-apply` for changes after the initial seed.
Use `snapper android-push-state` to read the opaque configuration revision before
activation or explicit global disable. Runtime `expected_configuration_revision`
compares that durable active/disabled head; initial null cannot become valid again
after a decision. See [Android push configuration](android-push.md) for the exact
JSON, immutable configuration IDs, disabled-state semantics and validation boundary.

### Wallet Credentials

Per-exchange trading credentials live in the `wallet_credentials` table
and are loaded by `CredentialResolver` during per-wallet executor
startup. Each row carries:

| Column | Description |
| --- | ----------- |
| `wallet_public_id` | UUID of the owning wallet (`(label, is_paper)` unique in `wallets` table) |
| `exchange` | Exchange identifier (`kraken`, `kraken_futures`, `walutomat`, `paper`) |
| `credential_type` | Envelope shape: `api_key_secret`, `rsa_pem`, `oauth`, or `paper` |
| `encrypted_payload` | Fernet-encrypted JSON envelope (shape depends on `credential_type`) |
| `label` | Human-readable description of the credential row |

Envelope shapes by `credential_type`:

- `api_key_secret` — `{"api_key": "...", "api_secret": "..."}` (Kraken, Kraken Futures)
- `rsa_pem` — `{"api_key": "...", "private_key_pem": "..."}` (Walutomat)
- `oauth` — `{"client_id": "...", "client_secret": "...", "refresh_token": "..."}`
- `paper` — `{"initial_balance": "10000.0"}` (paper wallets)

For live `kraken` credentials, follow the
[Kraken Spot API key permissions](#kraken-spot-api-key-permissions) below.

#### Seed profile format version 2

A seed profile is a self-contained declarative input. Every file stands
alone: there is no cross-file inheritance and no base/overlay merging.
Format version 2 makes operators and user memberships authoritative for
fresh bootstrap instead of deriving them from role permissions. The
loader rejects any other version at parse time so a stale profile fails
loud instead of silently receiving code-side defaults.

Required sections, all validated when the profile is parsed:

- `[profile]` with `name`, `format_version` and `tier` (1 = `data/seed`,
    2 = `proprietary/data/seed`, 3 = package-bundled). No defaults. `name`
    must equal the profile name the file is loaded as, so a renamed or
    mis-copied file fails loud instead of claiming to describe a state it
    does not seed. `tier` records where the profile is *authored* to live
    and is deliberately not cross-checked against the tier it resolved
    from: a deployment may keep a copy of a proprietary tier-2 profile in
    `data/seed`, so one authored file legitimately resolves from
    different tiers.
- `[runtime_owned]` with `user_roles` — the roles whose users, memberships
    and caps are minted at runtime rather than declared by any profile. An
    empty list is a deliberate statement; an absent section is an omission
    and is rejected. Every name must be a real role, and no `[[users]]`
    entry may hold a role the same file calls runtime-owned.
- `[[operators]]` entries with `label` and `description`. Labels are unique.
- Per-user `operators`, `primary_operator` and `readable_wallets`. They may
    be empty but never absent. A non-empty, duplicate-free `operators` list
    requires exactly one `primary_operator` from that list; an empty list
    requires `primary_operator = ""`. Usernames are unique.
- `[[settings]]` entries with `key`, `value`, `category` and `description`.
- `[[wallets]]` entries with `label` and `is_paper` (plus optional
    `description` and nested `[[wallets.credentials]]`, which require
    `exchange`, `credential_type` and `reconciliation_method`). `is_paper`
    has no default because it completes the wallet's natural key, and a
    defaulted one would quietly become a live-money wallet. The
    `(label, is_paper)` pair is unique.
- Optional `[[scope_grants]]` entries with `operator`, `wallet`,
    `wallet_is_paper`, `granted_by`, `scope_kind`, `note`, plus exactly one
    of `underlying` (for `scope_kind = "underlying"`) or `instrument` (for
    `scope_kind = "instrument"`).

Unknown top-level sections and unknown keys inside any table are
rejected rather than ignored, so a misspelled `[[scope_grant]]` fails
loud instead of vanishing.

Wallets are addressed by the natural `(wallet, wallet_is_paper)` key
because the `wallets` table is unique on `(label, is_paper)`. Every
operator label, `granted_by` username and wallet key referenced by a user
or a scope grant must be declared in the same file. `readable_wallets`
models read-only principals: a user whose role permissions include
`create:orders` or `impersonate:operator` may not declare one.

```toml
[profile]
name = "dev"
format_version = 2
tier = 1

[runtime_owned]
user_roles = ["ai_delegate", "ai_researcher"]

[[operators]]
label = "default"
description = "Default seed operator for single-user deployment"

[[users]]
username = "admin"
email = "admin@snapper.local"
password = "change-me-after-first-login"
role = "admin"
operators = ["default"]
primary_operator = "default"
readable_wallets = []

[[users]]
username = "operator"
email = "operator@snapper.local"
password = "change-me-after-first-login"
role = "operator"
operators = ["default"]
primary_operator = "default"
readable_wallets = []

[[users]]
username = "viewer"
email = "viewer@snapper.local"
password = "change-me-after-first-login"
role = "viewer"
operators = ["default"]
primary_operator = "default"
readable_wallets = []

[[wallets]]
label = "paper"
is_paper = true
description = "Paper-mode wallet (10k USD bootstrap)"

  [[wallets.credentials]]
  exchange = "paper"
  credential_type = "paper"
  reconciliation_method = "unclassified"
  initial_balance = "10000.0"
  label = "paper bootstrap"

```

Seed profiles are resolved in three tiers:
`data/seed/{profile}.toml`, then `proprietary/data/seed/{profile}.toml`,
then the package-bundled `src/snapper/data/seed/{profile}.toml`. The
bundled `dev.toml` seeds an open-source paper wallet with a paper
credential; maintainers may have a proprietary override with live
wallet credentials. The container image contains only the bundled
`dev.toml`. `make docker-migrate-dev` and `make docker-migrate-prod`
mount an existing checkout directory `proprietary/data/seed` read-only
for `db-seed`. Both targets validate the selected profile before `db-init`.
The container user needs to traverse the profile's directories and read the
file. If an override cannot be accessed, the check reports the error and
stops. On a fresh database, `db-seed` creates every declared
`[[operators]]` entry with its exact label and description, every
`[[wallets]]` entry, nested `[[wallets.credentials]]` rows, each requested
live reconciliation-method config, and exactly the user/operator
memberships declared by each user's `operators` and `primary_operator`
fields. A role does not imply a membership: a viewer with `operators = []`
receives no desk membership. The shipped `dev` profiles declare the `admin`,
`operator`, and `viewer` bootstrap users as members of the `default` desk.
The bundled `dev` profile also declares an `auditor` in the `default` desk,
with that desk selected as its primary operator. Proprietary profiles likewise
explicitly declare auditor desk memberships and a primary operator from that list. These memberships
provide operator context without adding mutation permissions: the auditor's
global read visibility and strict read-only ceiling come from its named
permission set. Tracked auditor profiles declare no personal read grants and
use passwords of at least eight characters. Profile owners choose their credential
format; symbols and ambiguous characters are supported without changing the
auditor's permissions.

These bootstrap entries apply only when the tenant graph is wholly fresh.
Production profiles must not bootstrap extra active human accounts with shared
default passwords, except for an explicitly authorized public auditor account
whose read-only role is verified before sharing access. Attach an existing
production viewer through the desk membership API instead.

`readable_wallets` and `[[scope_grants]]` are currently parse-and-validation
only; `db-seed` writes neither `wallet_user_read_grants` nor operator scope
rows. Personal read grants are never synthesized from a role or a desk
membership. Scope grants cannot safely be materialized during this phase:
`db-seed` runs before `run-static` has populated the symbol and underlying
reference rows, and the version-2 `instrument` field does not include an
exchange, so an instrument symbol can be ambiguous across venues. Provision
wallet scope through the supported runtime administration path after static
reference data exists.

For local UAT, `scripts/seed_demo.py` runs after static reference data is
available. It verifies that the seeded viewer is already a member of the
default desk, then idempotently gives that desk an instrument scope on the
required paper BTC demo market. The script fails on a missing membership or a
scope owned by another desk; it never creates a personal read grant.

The first successful demo insert also creates the local `ai_demo` delegate with
a cryptographically random password and prints that credential once, only after
the database transaction commits. Treat the command output as sensitive. An
idempotent rerun cannot recover the original password; rotate it with
`snapper reset-password ai_demo` instead.

If the profile has no wallets, the loader falls back to a single `default`
paper wallet with a `10000.0` initial balance. Re-running seed on an
established database does not repair or merge multi-tenant state: if any
seed-owned tenant row existed before the run (users, operators, memberships,
wallets, credentials, or reconciliation-method configs), both user creation
and the operator/wallet bootstrap are skipped as one unit. Settings retain
their independent insert-if-absent behavior. In particular, production
seeding does not add a missing viewer or auditor account, attach an existing viewer to a desk, or
reset any password unless that account is explicitly present in the selected
production profile on a fresh database. Attach an existing viewer with
`POST /api/auth/desks/{operator_public_id}/members/{username}` and have that user
log in again; membership exposes the wallet scopes already provisioned for
that desk, but does not create a scope grant.

For an established installation, create the exact missing auditor through the
supported user administration API, then verify its active role and read-only
permissions before sharing demo access. Do not use `seed_demo.py` to provision
this account: that command also creates paper trading data and desk scope.

The seed loader supports the `api_key_secret`, `rsa_pem`, and `paper`
envelope shapes. The `oauth` shape is accepted at the
credential-resolver layer but **not** by the current seed loader, so
OAuth credentials must be inserted through the REST `wallet_credentials`
create/rotate routes
(`POST /api/wallets/{wallet_public_id}/credentials`,
`POST /api/wallets/{wallet_public_id}/credentials/{credential_public_id}/rotate`)
rather than via seed.

The credential management REST surface AND the matching frontend UI
(`frontend/src/features/admin/CredentialManagement/`) are both
shipped. Day-to-day operators use the dashboard's Credential
Management view; headless callers can hit the REST routes directly
(curl / Postman — the snapper-mcp bridge does NOT expose
credential CRUD as MCP tools). Other recovery options
are re-running the seed against a clean DB or direct SQL surgery on
the encrypted payload as a last resort.

Wallet sections of a seed file (the `[profile]`, `[runtime_owned]` and
`[[operators]]` sections above are required in the same file):

```toml
[[wallets]]
label = "default"
is_paper = false

[[wallets.credentials]]
exchange = "kraken"
credential_type = "api_key_secret"
reconciliation_method = "unclassified"
api_key = "your-kraken-api-key"
api_secret = "your-kraken-api-secret"

[[wallets.credentials]]
exchange = "walutomat"
credential_type = "rsa_pem"
reconciliation_method = "spot_execution_replay"
api_key = "your-walutomat-api-key"
private_key_pem_base64 = "your-pem-base64-encoded"
```

Two wallets named `default` — one with `is_paper=true` and one with
`is_paper=false` — coexist via the `(label, is_paper)` unique index.
The seed loader encrypts every payload with the master-password Fernet
key before insert. Every seed credential requires
`reconciliation_method`. The accepted values are `futures_position`,
`spot_execution_replay`, `margin_ledger_replay`, and `unclassified`.
A real method is inserted atomically with its credential; `unclassified`
and paper credentials create no method-config row. Concrete adapter policy
allows only `futures_position` for Kraken Futures, the two replay methods
for Kraken Spot, and `spot_execution_replay` for Walutomat. Paper,
market-data-only, unreviewed, and unknown adapters reject every real method.
For an existing deployment, stop executors, migrate through revision `0026`,
classify each live credential through the administrative PUT endpoint, and
then restart. An omitted classification remains fail-closed as
`unclassified`; the migration never infers or backfills a real method.

### Trading Parameters

| Key | Default | Description |
| --- | ------- | ----------- |
| `instruments` | `{"kraken": ["*"], "kraken_futures": ["*"], "kraken_equities": ["*"], "walutomat": ["*"], "polygon": ["*"]}` | Instruments per exchange (`*` = all instruments) |
| `timeframes` | `["1m"]` | Candle timeframes (list) |
| `risk_max_leverage` | `1.0` | Maximum leverage |
| `risk_r_per_trade` | `0.005` | Risk per trade (0.5%) |

Additional runtime settings are also DB-backed and can be managed
through the Settings API/UI:

| Key | Default | Description |
| --- | ------- | ----------- |
| `ai_integration_enabled` | `true` | Feature gate for `/api/mcp`, `/api/ai-delegates/*`, and `/api/ai-researchers/*`; any stored value other than `true`, or a setting that cannot be read, returns `503 {"error_code":"feature_disabled"}` from them and hides AI integration in the frontend |
| `max_ai_delegates_per_owner` | `10` | Maximum active AI delegates per creator, including OAuth-created delegates. Integer from 1 to 50. |
| `max_ai_researchers_per_owner` | `5` | Maximum active AI researchers per creator. Integer from 1 to 50. |
| `feed_egress_enabled` | `false` | Load each feed publisher’s process-local VPN routes at startup. Public feeds wait when an eligible route is unavailable. |
| `public_direct_allowed` | `false` | Dev hosts only. The JSON boolean `true` permits a direct public reservation when no public VPN is usable. Production never sets this. Hosts without an `egress_pool` wait for a VPN route unless the dev opt-in is enabled. |
| `executor_egress_via_vpn_pool` | `false` | The JSON boolean `true` prefers the VPN for executor traffic. If no VPN route can be reserved, the executor uses the private whitelisted route. A proven VPN connection-setup failure permits one private HTTP attempt. Restart executors after changing this setting. |
| `kraken_equities_realtime_ws_enabled` | `false` | Use Kraken Equities authenticated realtime market-data WS when token mint succeeds; fallback remains the public delayed feed |
| `kraken_equities_realtime_wallet_public_id` | `""` | Optional wallet pin whose `exchange='kraken'` Spot API key/secret mints Kraken Equities realtime WS tokens: a wallet public id used verbatim, or `label:<wallet-label>` resolved at runtime to the single matching live wallet (fails closed to the delayed feed on zero/multiple matches); empty auto-selects an active Kraken Spot `api_key_secret` wallet |
| `kraken_spot_api_levels` | `{}` | JSON object with the confirmed Kraken API level of a Spot account by wallet public ID: `intermediate` or `pro`. A wallet without an entry counts as `starter`, the lowest level. See [Kraken's limit on private requests](operations.md#krakens-limit-on-private-requests). Restart executors after changing this setting. |
| `egress_pool` | unset | JSON tunnel-pool definition, validated as `EgressPoolConfig` at startup. The `private_fallback_route_id` is reserved for private traffic. An absent, invalid, or disabled pool supplies no public VPN routes. See [snapper-egress.md](snapper-egress.md) |
| `paper_instruments` | `{"kraken": ["BTC-USD", "EUR-USD"], "kraken_futures": [], "walutomat": ["EUR-PLN", "USD-PLN"]}` | Source exchanges and symbols replayed by paper feeds |
| `backfill_days` | `30` | Default historical backfill window |
| `risk_max_drawdown` | `0.15` | Maximum portfolio drawdown threshold |
| `log_level` | `INFO` | Application log level |
| `log_json` | `false` | Emit structured JSON logs |
| `ws_reconnect_max_delay` | `10` | Maximum WebSocket reconnect delay in seconds |
| `rest_retry_max_attempts` | `5` | REST retry attempt cap |
| `rest_retry_backoff_base` | `0.2` | REST exponential-backoff base delay in seconds |
| `rest_retry_max_delay` | `2.0` | REST retry maximum delay in seconds |
| `rest_circuit_failure_threshold` | `5` | Failures before the REST circuit opens |
| `rest_circuit_reset_timeout` | `30` | Seconds before the REST circuit attempts reset |
| `zmq_heartbeat_interval_ms` | `1000` | ZMQ heartbeat interval |
| `recon_balance_threshold` | `1.0` | Absolute balance mismatch threshold for reconciliation warnings |

Migration `0079` adds both limit settings under `ai_integration` in Settings.
The migration owns the initial rows and preserves existing values on upgrade.
Fresh databases receive these rows before `db-seed` applies the profile.
Downgrading to `0078` deletes both settings and their version history, including
operator edits. Re-upgrading to `0079` recreates the defaults.
Changes apply on the next provisioning attempt. Lowering a limit leaves existing
principals active. Deactivation frees a slot, and removing a limit setting
restores its default.

The API, feed publishers, and snapshot commands read `public_direct_allowed`
as a standalone DB setting at startup. Only the JSON boolean `true` enables
it. The dev fallback can operate with an absent, invalid, disabled, or
exhausted VPN pool. Every opted-in process logs a startup warning and
warns when an exchange first reserves direct in each fallback episode.

Kraken Futures startup uses a fixed public `load_markets` discovery policy: at most
three attempts for completed HTTP `503` GET responses, with asynchronous waits of
one then two seconds. Each attempt uses the existing egress selector and releases
its route before waiting. The connect owner fences late callbacks that have not
entered the routed call and drains its admitted worker before cancellation cleanup.
This policy is independent of the DB-backed `rest_retry_*` settings and retains the
current CCXT timeout and CORE startup budget. Authentication failures, other HTTP
statuses, programming errors and ambiguous dispatch errors propagate without retry.

The trade runtime always uses the durable (outbox-driven) dispatch
path. The engine writes `TradeCommand` rows to the database; the
`OutboxDispatcher` picks them up and publishes to ZMQ. Stale `CREATED`
create/submit commands older than `TRADE_COMMAND_DISPATCH_TTL_S` (see
[Trade Runtime Safety](#trade-runtime-safety)) are CAS-expired to
terminal `EXPIRED` instead of published — cancels and replaces are
exempt — and the engine releases its in-flight intent via a synthetic
expired event. Executor-side `VenueEvent` writes are fail-closed for
pre-acceptance events — a failed persist raises before the executor
acknowledges the venue event; once the venue has accepted an order, a
failed `order_accepted` persist no longer aborts the flow and the
executor's recon loop retries the durable write each cycle.

### Live-Trading Interlock (Kill Switch)

A DB-backed kill switch gates every live (non-paper) order submit. It is
a `settings` row, not an env var, seeded `halted` under category `risk`.

| Key | Default | Description |
| --- | ------- | ----------- |
| `live_trading_mode` | `halted` | Live-trading interlock: `halted`, `reduce_only`, or `enabled`. Only `enabled` admits non-paper submits. Any other text is refused, even with an extra space or line break, and the key can't be deleted. |
| `live_max_order_notional_eur` | `25` | Maximum EUR notional per live order. Accepts a finite, strictly positive decimal. |
| `live_market_order_notional_buffer` | `0.01` | Fraction added to the market mark when estimating the EUR notional bound. Accepts a finite, nonnegative decimal. |
| `live_wallet_max_exposure_eur` | `100` | Maximum gross EUR exposure of each live Kraken spot wallet, shared by every principal using it. Accepts a finite, strictly positive decimal. |
| `live_wallet_loss_limit_eur` | `50` | Cumulative EUR loss since sealing that triggers the [automatic live halt](operations.md#automatic-live-loss-halt). Accepts finite decimal strings greater than zero and at most 50. |
| `live_cap_reduction_exemption_enabled` | `false` | Administrator opt-in for [proven position reductions to exceed live size caps](operations.md#live-caps-and-closing-orders). A stop may then also exceed the limits of the user or delegate who created it. Accepts the strings `"true"` and `"false"`. |
| `live_wallet_settlement_delay_seconds` | `60` | Seconds after Kraken's report of a finished order before an account snapshot can confirm it. Accepts 30 to 3600. |

Migration 0084 and the dev seed install `live_wallet_loss_limit_eur` in
the database. There is no environment override. A missing, invalid or
unreadable value falls back to **50 EUR**, even if a lower limit was intended.
An active human administrator with `configure:system` uses the audited
`POST /api/settings/live_wallet_loss_limit_eur/set` endpoint with the usual
`setting_update` envelope and a string value. Generic writes and removal
are refused. A change affects the current budget and preserves its anchor.

The executor interlock (`src/snapper/messaging/executors/base.py`) reads
`live_trading_mode` fresh from the database on every non-paper submit — never
the ZMQ-refreshed cache, so a lost `system.settings` broadcast can never
leave a stale kill switch — under a hard 2 s read timeout so a wedged
database cannot starve the serialized per-wallet handler. Paper venues
are exempt and always pass (the discriminator is the executor's venue,
never the caller-supplied `order.mode`). The read is fail-closed: any
failure mode — no settings service, timeout, query/decrypt error, a
duplicate active row, a missing row, or a value that is not exactly one
of the three accepted strings — blocks the submit with reason
`live_trading_mode_unavailable`, a blocking sentinel distinct from a
deliberate `halted`. Currently, `reduce_only` blocks like `halted` (differing
only in the observability reason). A submit blocked by `halted` or
`reduce_only` gets a durable `order_interlock_blocked` disposition and is then
REJECTED, so a replayed frame can never execute after the mode later
flips to `enabled`. After a failed read the executor holds the order instead,
because no operator chose to block it. Flipping to `enabled` is an explicit
operator money-risk action.

The database migration installs the two notional settings in the `risk`
category. Live admission reads the applicable values fresh. A buy limit
uses the executable quantity and limit price. The notional bound for a
sell limit uses the higher of its limit and the buffered one-minute mark.
A market order uses the executable quantity and the buffered mark. Actual
market fills can exceed the estimate. USD-quoted orders use fresh USD/EUR FX evidence.
The mark and FX evidence may be at most five minutes old, measured from
the end of the source interval or the current time for an open interval.

The cap applies to the full notional after lot sizing, including leveraged
orders, implicit shorts, and automated closes. Live orders with missing
or invalid settings, unsupported terms, unavailable evidence, or a bound
above the cap are refused with `live_order_notional_cap_exceeded`. A human
or delegate also needs an active caps row with at least one configured
submit cap, otherwise admission returns `live_caps_row_required`. The
executor repeats these checks and records its refusal before publishing
REJECTED. Paper venues are exempt from these live checks.

For Kraken spot, admission also limits the gross exposure of the whole
wallet. The total is the sum of three counts:

1. Held spot balances and gross margin positions at fresh marks. EUR cash is
    excluded. USD cash counts.
2. The unfilled remainder of every open Kraken order that Snapper did not
    reserve, for example one placed by hand.
3. Every reservation that is not closed.

Exactly 100 EUR is allowed at the default cap. The same fill may count twice
for a while. A covered exit and the holding it sells are one exposure and count
once. The order command and its reservation commit together under a
database fence for the wallet, so concurrent principals and processes share
one total. Before each send the executor takes a new account snapshot,
repeats the check with current marks, and records a one-time send claim with
the quantity and deadline it sends.

An order is budgeted at the larger of two values: its own price, and the EUR
mark that will value the position it opens. The cap is checked when an order is
admitted and again when it is sent. Later price moves can take the wallet above
100 EUR, and a market order has no price bound at Kraken, so its fill can cost
more than the estimate.

A reservation moves in these steps:

1. It counts in full until Kraken reports the exact order as closed, canceled
    or expired with an explicit executed quantity. A missing quantity is never
    read as zero.
2. The first complete account snapshot requested at least
    `live_wallet_settlement_delay_seconds` after that report reduces the
    exposure charge for a filled order to the executed quantity, provided
    durable fills account for Kraken's report.
3. The reservation closes when two consecutive complete snapshots, both
    requested after that delay, agree and the durable fills account for the
    report. This also applies when Kraken reports zero executed. They agree
    when they show the same quantity of what the order trades: the asset
    balance for a cash order, or the long and short sizes of the pair for a
    margin order. Deposits of other assets, fees and later closes do not
    prevent agreement. A failed or partial read starts the count again. At
    least ten seconds lie between the last answer of the first snapshot and the
    request of the second. Two quick snapshots could show the same outdated
    answer.
4. One pair of snapshots closes at most one filled order, the one Kraken
    reported first, and neither snapshot serves another pair. Several filled
    orders therefore close one after the other.

A snapshot attempt that a crash interrupts leaves no record. Both snapshots of a
pair still have to be complete and agree.

The evidence in `live_wallet_observations` says when the last answer of a snapshot
arrived (`answered_at`) and whether the snapshot has closed a filled order
(`closed_fill`). So the ten seconds also hold when the version of Snapper changes:

- **After an update** from a version without this rule, the first snapshot confirms
    nothing. The second one can.
- **After a rollback,** the older version doesn't use the snapshots of the newer one,
    because they are all stored as `spent`. A filled order closes with two snapshots of
    the older version. Until then, an operator release that only newer snapshots have
    confirmed counts as open again.

The retention scheduler deletes wallet observations older than 30 days in
batches. It keeps each wallet's two newest attempts, its newest identified
account observation, and its newest observation per account while it has a
reservation without a closed fact. Reservation records and facts remain in the
ledger.

An ordinary operator release needs two consecutive agreeing reads. For each
wallet, cleanup keeps the first observation taken strictly after its earliest
such release and every later ID, including failed attempts. This preserves
the order the reader checks even if the clock moves backwards. These rows
have no expiry, even after confirmation. A release marked
`account_unreachable` needs no confirming reads and starts no retention period.

The scheduler logs each wallet purge count and records it, with any
error, in its run summary; a failure keeps the count of the batches that had
already committed.

The cleanup is opt-in and off by default. It runs only when
`RETENTION_WALLET_OBSERVATIONS_ENABLED` is `true`, ignoring case and surrounding
whitespace. Ordinary dotenv quoting is decoded first, so
`RETENTION_WALLET_OBSERVATIONS_ENABLED="true"` in `.env` enables it and a quoted
`"false"` does not. An absent value, any other value such as `1`, `yes` or `on`,
and a `.env` line that python-dotenv cannot parse, such as
`RETENTION_WALLET_OBSERVATIONS_ENABLED="true",`, all leave it off.

A truthy `RETENTION_DRY_RUN` or `RETENTION_DISABLED` (`1`, `true` or `yes`)
vetoes the cleanup. Each tick reads the opt-in and both vetoes together from
one settings snapshot, before any archive work, and keeps that decision for the
whole tick. The environment wins over `.env` for all three, and a veto set only
in `.env` still stops the cleanup. The archive policies and the scheduler keep
reading `RETENTION_DRY_RUN` and `RETENTION_DISABLED` from the environment only.

To enable it in the production compose deployment, add
`RETENTION_WALLET_OBSERVATIONS_ENABLED=true` to the host's `.env`, which the
`snapper` service loads through `env_file`, or to that service's `environment`
block, and recreate only that service with `make restart-backend`
(`docker compose up -d --no-deps --force-recreate snapper`).

The next tick, including the eager tick at startup, starts deleting. Remove the
line and recreate the service again to turn the cleanup off. The shipped compose
files and `.env.example` leave the value unset.

On PostgreSQL each batch runs under `READ COMMITTED`. A single statement
rechecks every protection for the selected IDs, locks the rows that pass with
`FOR UPDATE SKIP LOCKED` in a materialized CTE, and deletes only those IDs.
Rows that an overlapping run holds locked are left to that run, and each batch
lookup starts after the last ID of the previous batch, so a batch that deletes
nothing cannot be selected again in the same tick. The position carries over to
the next tick and wraps to the start of the table when a lookup reaches its end,
so rows that stay locked for longer than one tick's budget cannot starve the
rows after them. Each sweep fixes its upper bound, the highest stored ID, when
it starts, and rows stored later wait for the next sweep, so a sustained backlog
of new eligible rows cannot keep the cursor from wrapping. A server restart
starts again from the beginning.

When a filled order has not closed 10 minutes after Kraken's report, the notify
sidecar sends one safety-critical alert per order to every user with
`read:system_status`.

A submit without an answer closes only when Kraken lists the client order ID
in neither open nor closed orders, in a lookup made after the order's deadline
plus the settlement delay. Snapper stores the first Kraken order ID it sees for
an order, from any answer. Once it knows one, the order never closes by absence.
Every AddOrder carries a `deadline` 30 seconds
ahead, after which Kraken's matching engine rejects a late request. The
deadline does not limit how long an accepted order rests. A definitive
rejection and a failure before the send close the reservation at once.

Right after a placement, Snapper waits at most 5 seconds for the wallet lock to
store the Kraken order ID. An account reading normally holds the lock for about a
second, but it can take longer when Kraken is slow or limits requests.
Then the log says `Kraken ID of order ... is not stored yet`, and the next
account reading stores the ID first. It waits up to 60 seconds for the lock.
Only if that fails too, the alert `Kraken order ID could not be stored` goes
out. There is no alert when the account reading itself has stored the ID in the
meantime. Until then only the executor's memory holds the ID. If the executor
restarts first, the next account reading asks Kraken for the order by its client
ID.

An order whose send was never claimed closes without Kraken. The claim commits
under the wallet fence before anything is sent, so while Snapper holds that
fence a missing claim proves that the order never left. A closed reservation
can't be claimed either, so a late message can't send the order afterwards. The
executor closes such a reservation when it receives a command older than
`TRADE_COMMAND_DISPATCH_TTL_S`, and at the start of each reconciliation cycle
for orders dispatched at least `max(120 s, 2 × TTL)` earlier that it doesn't
track. This works during a Kraken outage, whatever the order's age. Any sign of
the order at Kraken keeps the reservation.

Snapper values Kraken Earn balances using the underlying asset price.
An unresolved balance prevents approval of new exposure. A reduction
still needs verified coverage in the asset being sold.

For exit coverage, Snapper subtracts a sibling's full sent quantity from the
held quantity until its reservation closes. Claims apply to the same side
across pairs of the same base asset. Partial fills, a terminal report and
cumulative execution reports leave the claim in place, even after the exposure
charge has settled. Orders placed outside Snapper count by their working
remainder.

When a live strategy signal caps a Kraken cash sale with `max_close_base_qty`,
Snapper also checks how much of the asset the strategy still owns. It checks
at reservation and again before sending the rounded order. The reservation
keeps the configured `ai_review_strategy_public_id` for reviewed strategies
and the stored signal owner name for other strategies. A rule-based exit
needs no new review. Its ownership comes from approved strategy entries on
the same wallet and instrument. A booked outflow or an outstanding sale on
another pair can reduce the available quantity.
If the strategy's remaining share cannot cover the sale, Snapper refuses it
with `live_wallet_exit_not_covered` even if the wallet holds enough in total.

Wallet reconciliation compares Kraken's reported execution with durable fill
events. Only fills with an execution or trade ID account for the reported
quantity. A redelivery counts once. Totals are compared on the instrument's
quantity step when available. A contradictory cumulative or fill holds the
whole claim and triggers an immediate safety-critical ERROR page on the next
scan under a latched halt. Wallet owners and users with `reset:live_halt`
receive the page.

Cash and margin do not cover each other. A margin order without
`reduce_only` could open the opposite side, so it counts in full. A market buy
of `EUR-USD` has no price to measure, so it counts in full too. A cash sell or
reduce-only order that exceeds the holding is refused with
`live_wallet_exit_not_covered` at the send boundary. If it fits the holding but
exceeds the holding minus sibling claims, it is refused with
`live_wallet_exit_contested` and can retry. Under the live halt latch,
an exit that fits the holding but exceeds the holding minus sibling claims
defers as `live_halt_reduction_unproven` and can retry. The observed settlement
wait is 60–300 seconds under normal operation. See
[Exits waiting for settlement](operations.md#exits-waiting-for-settlement)
for the owner manual stop path.

USD cash counts toward the cap. A BTC/USD sale covered by held BTC can go
through even when the wallet is full. If the USD received is worth more than
the BTC at its current mark, the wallet can end up above the cap by the
difference. New entries are refused while the total remains above the cap.
Selling BTC for EUR removes the sold BTC from the total because EUR cash is
excluded.

Two operating rules are not enforced across hosts:

- One Kraken account backs one live wallet. Snapper reads the account's internal
  identifier with each API key and refuses a second wallet on the same account
  while the first one is live or has a counted order there. Two databases cannot
  see each other.
- All processes that submit or reconcile live orders run on one host with a
  synchronized clock. The absence rule compares the local clock with a deadline
  that Kraken enforces. The settlement delay is at least 30 seconds, so absence
  never counts sooner than 30 seconds after the deadline.

After a Kraken credential rotation, restart the executor. The old executor
refuses new orders and cannot settle reservations with the old credential.
It can cancel orders with the loaded credential only while that key remains
valid. If the old key was revoked, cancels cannot work until the restart.
Each wallet refresh resends the credential alert while the mismatch persists.
If Snapper cannot store an accepted order's Kraken ID, the running executor
keeps that ID and retries the ledger write at each wallet refresh. It resends
the alert until the write succeeds. These retries only write the ledger.
Notify logs errors handling a safety notice and keeps listening. It records
one alert per user with `read:system_status` for each stale credential revision
or order ID.
A key of another Kraken account is refused while orders sent to the old
account are unresolved.
Put the old key back to let them settle. If that account is unreachable, an
administrator can release them one by one with
`snapper live-wallet-release --old-account-unreachable`.

The other refusals are `live_wallet_exposure_cap_exceeded` and
`live_wallet_exposure_unverifiable`, which means that account evidence is
missing, failed, or older than 90 seconds. The executor refreshes it at
startup, during reconciliation, and before each submit. Before a submit, the
three requests normally take about a second in all. They wait when
[Kraken's limit on private requests](operations.md#krakens-limit-on-private-requests)
leaves no room, for at most 25 seconds. An order whose dispatch TTL
ended meanwhile is not sent. An order that can only reduce the position and is
refused with `live_wallet_exposure_unverifiable` tries again until its dispatch
TTL ends; an entry does not.

Two cases need an operator: Kraken reports a finished order with an executed
quantity that is missing or larger than reserved, or it acknowledged an order
that it later lists nowhere.
Use [`live-wallet-release`](cli.md#live-wallet-release) for them.
The settlement delay starts when periodic reconciliation or a release attempt
first sees the finished order, even if its executed quantity is unusable.
The first real release attempt that sees the report saves it even when release
is refused. An unusable report keeps the full reservation in place, and a later
usable report starts its own settlement delay. A dry run leaves the ledger
untouched. After an operator close, the full exit claim remains until the
last two complete snapshots were requested after the close, at least ten seconds
apart, and agree on the order's position.

The remaining risk is a stale answer from Kraken. If it served the same
outdated position in two snapshots, both requested after the settlement delay,
one filled order would stop counting too early. Each further pair of stale
snapshots could release one more order. The total above the cap is therefore not
limited to one order's per-order cap. It grows with every stale pair.

Migration 0082 refuses a schema downgrade while any of its three ledger tables has rows.

The standalone `scripts/test_live_orders.py` scenarios create fresh client
order IDs without durable CREATE admission. The probe refuses these live
orders even with `--allow-live-orders` and `live_trading_mode=enabled`.
A mode read, an EUR notional bound and valid credentials cannot substitute
for the original command and its [order-resolution guard](operations.md#order-resolution-guard).
Kraken verifies both records again when claiming the send under the wallet
fence. The direct Walutomat and Futures probe paths also refuse live orders.

The halt and loss checks still apply to admitted Kraken spot orders. When
a stop commits while a probe is on the wire, cancellation is best effort
and a marketable order can still fill. Walutomat and Kraken Futures lack
a transactional halt check at send time. Live submissions return
`live_halt_unfenced_venue` even with the latch released. Cancels and paper
trading are unaffected.

With open positions, use the [live halt](operations.md#wallet-wide-live-halt)
first. Leave the mode enabled for proven reductions until the wallet is flat.
Setting `live_trading_mode=halted` blocks every live submit, including sells.

The one-shot round trip reads this same row. It claims a buy only while the
mode is `enabled`. If the mode changes, or a halt is recorded for that
wallet and strategy, the journal finishes as `incident` and any working
venue order is left in place for the operator. See
[One-shot round trip](strategies.md#one-shot-round-trip).

#### Kraken Spot API key permissions

When creating or rotating a live `kraken` wallet credential, use the
permissions below for the wallet cap, execution and reconciliation paths you
run. **Keep the Funds permissions – Withdraw setting off.** Keep Funds
permissions – Deposit, Earn, Data – Export data and every other permission
not listed below off as well; Snapper needs none of them.

| Private endpoint | Snapper use | Kraken API key permission | Official reference |
| --- | --- | --- | --- |
| `POST /0/private/GetApiKeyInfo` | Identify the account behind the key | None | [Get API Key Info](https://docs.kraken.com/api-reference/account-data/get-api-key-info) |
| `POST /0/private/OpenOrders` | Inspect working orders for exposure, reconciliation and recovery | Orders and trades – Query open orders & trades | [Get Open Orders](https://docs.kraken.com/api-reference/account-data/get-open-orders) |
| `POST /0/private/ClosedOrders` | Look up terminal orders for settlement and recovery | Orders and trades – Query closed orders & trades | [Get Closed Orders](https://docs.kraken.com/api-reference/account-data/get-closed-orders) |
| `POST /0/private/QueryOrders` | Look up a known venue order ID and its associated trades | Orders and trades – Query open orders & trades or Query closed orders & trades, depending on order status | [Query Orders Info](https://docs.kraken.com/api-reference/account-data/query-orders-info) |
| `POST /0/private/Balance` | Read total spot holdings for wallet exposure | Funds permissions – Query | [Get Account Balance](https://docs.kraken.com/api-reference/account-data/get-account-balance) |
| `POST /0/private/BalanceEx` | Read balances through CCXT | Funds permissions – Query | [Get Extended Balance](https://docs.kraken.com/api-reference/account-data/get-extended-balance) |
| `POST /0/private/OpenPositions` | Read open margin positions for exposure and reconciliation | Orders and trades – Query open orders & trades | [Get Open Positions](https://docs.kraken.com/api-reference/account-data/get-open-positions) |
| `POST /0/private/AddOrder` | Submit an order | Orders and trades – Create & modify orders | [Add Order](https://docs.kraken.com/api-reference/trading/add-order) |
| `POST /0/private/CancelOrder` | Cancel an order | Orders and trades – Create & modify orders or Cancel & close orders | [Cancel Order](https://docs.kraken.com/api-reference/trading/cancel-order) |
| `POST /0/private/GetWebSocketsToken` | Authenticate the private execution feed and, when enabled, the realtime Kraken Equities feed | WebSocket interface – On | [Get Websockets Token](https://docs.kraken.com/api-reference/trading/get-websockets-token) |
| `POST /0/private/TradeBalance` | Read margin account totals | Orders and trades – Query open orders & trades | [Get Trade Balance](https://docs.kraken.com/api-reference/account-data/get-trade-balance) |
| `POST /0/private/Ledgers` | Read account ledger history | Data – Query ledger entries | [Get Ledgers Info](https://docs.kraken.com/api-reference/account-data/get-ledgers-info) |
| `POST /0/private/QueryTrades` | Resolve trade IDs when verifying one-shot fees | Orders and trades – Query closed orders & trades | [Query Trades Info](https://docs.kraken.com/api-reference/account-data/query-trades-info) |
| `POST /0/private/QueryLedgers` | Verify exact ledger entries for one-shot fees | Data – Query ledger entries | [Query Ledgers](https://docs.kraken.com/api-reference/account-data/query-ledgers) |
| WebSocket v2 `executions` | Subscribe to order status and fills | WebSocket interface – On for the authentication token. Snapper also needs Query open orders & trades for the REST calls above. | [Executions](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/executions) |

### Futures Target Keeper

The executor of a Kraken Futures wallet runs a small loop, the futures target
keeper. It holds what a paper strategy decided, with at most one position in
`BTC-USD-PERP` and one in `ETH-USD-PERP`. Database settings steer it. The
loop reads them in every pass, so a change needs no restart.

| Key | Default | Description |
| --- | ------- | ----------- |
| `futures_keeper_switch` | not set | `off`, `dry_run` or `on`. Anything else counts as `off`, also a missing value. |
| `futures_keeper_targets` | not set | JSON object with one entry per contract. Nothing is opened in a contract without a valid entry. |
| `futures_keeper_request` | not set | The last live `flat` (no-position) request of an operator as JSON. Live manual opening tests and durable keyed closes are stored in the `futures_keeper_requests` table (bound to the wallet and verified Kraken Futures account identity); any legacy live opening test left in `futures_keeper_request` is ignored. |
| `futures_keeper_rehearsal` | not set | The last request for `dry_run`, of an operator or of an assistant with the scope `snapper.futures`. It never replaces or delays anything with real money. As long as it is not set, a `dry_run` request that an older version stored in `futures_keeper_request` still counts. |
| `futures_keeper_owner_web_enabled` | `false` | Opens new bounded manual positions from the owner web page only when set to JSON `true`. Existing positions can still close while it is off. |

- **`off`:** nothing is opened. A position that is already open is still closed
    at its end.
- **`dry_run`:** the loop reads the real prices and plays its orders. None of
    them leaves.
- **`on`:** the loop sends real orders. It opens only while `live_trading_mode`
    is `enabled` and the stop is released. Closing needs neither.

These orders go straight to Kraken. The outbox and the limits of the section
above don't apply to them. Their limits are the ones below, and the code never
opens more than 0.0008 BTC or 0.03 ETH.

**One wallet only:** the settings have no wallet in them, and the loop runs once
for every active Kraken Futures wallet. With two such wallets, also with one of
them on Kraken's demo, each of them trades the same targets. So have only one
before you set the switch to `on`.

A durable close with `manual_dispatch_refused` is waiting for the
executor to load a verified credential for the opening’s original native
account and environment. The request remains visible. Restore that
credential and restart the executor so the keeper can resume the close.

Revision `0105` adds the browser origin and close verification status to
durable keeper requests. Both columns have a default in the database, so the
image before this revision can run on the new schema. It doesn't know which
requests come from the browser. So before you go back, disable new browser
openings, resolve queued and unsettled browser requests and close their open
rounds with the original account. Then start the earlier image, but not its
migration, because it doesn't know revision `0105`. A downgrade isn't needed
for that. If you want to remove the two columns, downgrade to the parent
revision with the newer image first. The receipts and the keeper journal
remain in place.

An example for `futures_keeper_targets`:

```json
{
    "ETH-USD-PERP": {
        "strategy_name": "example",
        "value_usd": "25",
        "zone": "Europe/Berlin",
        "open_from": "09:00",
        "open_until": "10:00",
        "close_at": "15:00",
        "equity_floor_usd": "50",
        "loss_limit_usd": "20"
    }
}
```

| Field | Meaning |
| ----- | ------- |
| `strategy_name` | Name under which the paper strategy stores its signals. |
| `value_usd` | Wanted value of the position, at most 25. |
| `zone` | Time zone of the three times. |
| `open_from`, `open_until` | An opening order leaves only between these times. |
| `close_at` | From here on the position is closed, whatever the settings say by then. |
| `equity_floor_usd` | Value of the futures account that an opening order needs, at least twice `value_usd`. |
| `loss_limit_usd` | Configured shared keeper loss cap in USD. The strictest target cap and the owner ceiling constrain the result for each wallet and mode. |

An example for `futures_keeper_rehearsal`:

```json
{
    "instrument": "ETH-USD-PERP",
    "mode": "dry_run",
    "side": "buy",
    "size": "0.005",
    "asked_at": "2026-01-18T12:00:00Z",
    "asked_by": "admin"
}
```

With `null` for both `side` and `size` the loop closes what it holds in this
contract, and what the strategy wanted until then doesn't count any more. With the
number of a test in `ends_round` it closes only that test, and the strategy counts as
before. A test by hand starts within five minutes or not at all, and it ends
after an hour. It doesn't start either if the strategy opens a position first.
The commands [`futures-keeper flat` and `futures-keeper test-target`](cli.md#futures-target-keeper)
write the setting for their mode and say what became of the request.

What the loop reports is described in
[Futures target keeper](operations.md#futures-target-keeper).

### Market Persist Policy

Live market-data publishers publish ZMQ frames, while DB persistence is
controlled by these settings so high-volume feeds can be cache-first:

| Key | Description |
| --- | ----------- |
| `market_persist_ticks` | Persistence mode for tick rows |
| `market_persist_trades` | Persistence mode for trade rows |
| `market_persist_candles` | Persistence mode for candle rows |
| `persist_intermediate_candles` | When `false` (default) only the FINAL bar per native window is persisted (the native finalizer eliminates intra-minute SCD2 churn); `true` also persists in-progress `complete=false` bars, superseded by the final. ZMQ publishes every frame regardless. |
| `spot_trade_built_shadow_enabled` | When `false` (default) Kraken Spot trade-built 1m candles are not persisted; `true` writes them to `shadow_candles` only for native-vs-trade-built A/B checks. |
| `spot_candle_source` | Kraken Spot live 1m source. Default `native` keeps venue OHLC unchanged; explicit `trade_built` switches live 1m bars to the trade stream. Read at feed startup: the live subscription source is fixed when the publisher subscribes, so a change takes effect only after a `snapper-feed` restart (a live settings broadcast refreshes the cached value but does not re-subscribe). |
| `trade_built_finalize_grace_seconds` | Seconds to wait after a trade-built minute closes before finalizing it. Default `12` absorbs late Kraken trades. |
| `spot_completion_follows_consumer` | Kraken Spot in `trade_built` mode only. When `true` (default), the minute-completion sweep and the higher-timeframe seal and forward fill follow the completion marks that the trade-built producer puts into the candle queue, instead of the wall clock, so neither runs ahead of a lagging candle consumer, and live windows are authored at the time their evidence became final. `false` restores the wall-clock sweep and flush and processing-time window authors from the next call, without a restart. Read live. |
| `trade_built_max_consumer_lag_seconds` | Kraken Spot in `trade_built` mode only. When positive, a bar or completion mark taken more than this many seconds after its acquisition discards the queued backlog: the trade candle builder is kept, the lost minutes are reported, and the native catchup is asked to reconcile them. Default `0` never discards. Read live. |
| `candle_forward_fill` | When `false` (default) the higher-TF synthesis flush emits only data-backed bars; `true` forward-fills empty higher-TF windows with a flat carried-close bar. Enable ONLY for continuous-corpus venues (24/7 crypto like Kraken spot); leave off for session-based equities where it would manufacture non-trading-day bars. |
| `candle_minute_completion` | When `false` (default) the base `1m` plane stays trade-driven and gappy. When `true`, a venue that supports it (Kraken spot in `trade_built` mode, Kraken futures) also emits a flat carried-close bar (`open = high = low = close = vwap = prior close`, `volume = 0`, `trades = 0`, `complete = true`, `source = synthesized`) for every minute it OBSERVED the venue live and in which the instrument did not trade, so every subscribed instrument has a candle at every minute boundary. Gated on live evidence: a minute the publisher did not witness edge to edge, a symbol whose `trade` subscription is not confirmed, and a symbol with no in-session close all produce NO row. Enabling it is roughly a five- to sixfold increase in daily `candles` rows on Kraken spot, on a table with no retention policy, and it shifts higher-timeframe open/close for windows whose first or last minute was tradeless — approve both first. Switching OFF takes effect at the next minute boundary; switching ON wants a `snapper-feed` restart so the higher-TF flush grace widens with it. |
| `candle_identity_window_snapshot` | When `true` (default), the Kraken spot publisher resolves the public id of a new candle key from a window identity snapshot. The snapshot is one fenced read of every known instrument's identity at that timeframe and opening, and it answers for two monotonic seconds after the read returned. Without it the publisher runs one fenced lookup per key, which cost the consumer 8 to 15 s of every minute on production (2026-11-11). Keys with a live write of this process that is not known to be committed (pending reservations, unacknowledged resolutions and queued rows) are excluded from the read, and a catchup or repair write drops the snapshots of its windows first. The concession is the read's own duration plus up to two seconds of additional observation staleness, including bypassing a reconciliation wait that another process starts in between, so such a commit may not be adopted at publication; the stored row keeps one id. `false` restores the per-key lookup for every later resolution, with no restart; ids already published do not change. |
| `candle_identity_deterministic_from` | Empty (default), or an ISO-8601 UTC instant on a whole minute, for example `2026-11-12T23:00:00Z`. Every writer gives a new candle key its deterministic id: a custom UUIDv8 built from SHA-256 of the instrument, timeframe and opening, with the opening as its first 48 bits (`snapper.candle.public_id.v1`). Keys created before that code shipped keep their random UUID7 ids. From this instant on, the Kraken spot publisher answers a key whose opening is at or after it with the deterministic id directly, with no fence, window snapshot, reservation or database read, so publication and storage agree across processes without the window snapshot's two-second concession. Set it only once every candle-writing runtime, host CLI checkouts included, runs code that mints deterministic ids, and only to a later instant; moving it earlier, or setting it before that, is unsafe. A malformed value is ignored with one warning per distinct value. The heartbeat reports, as `meta.venue.candle_identity.deterministic_from`, the value each publisher's resolver read at its latest persisted resolution; it is `null` until the first one, so after setting or clearing the value, wait for a resolution (new keys arrive every minute) before reading it. Clearing it returns every key to the window snapshot and per-key lookup, which then read the stored, deterministic ids. `snapper check-candle-identities --from <instant>` verifies stored ids read-only. |
| `candle_single_source` | When `false` (default) the `/api/candles` smart route derives `5m/15m/30m` on-read from the 1m cache; `true` serves those frames from the persisted `candles` plane, closing the cache-vs-persisted dual-source hazard. Keep off until the persisted higher-TF plane is populated and `verify-candle-coverage` passes. `1m` stays cache-served and `1h/4h/1d` are already DB-served. |
| `candle_read_gap_fill_minutes` | Longest run of absent 1m bars the `/api/candles` façade bridges with carried-close `volume=0.0` bars. Default `60`; `0` disables it and serves the sparse series verbatim. A venue publishes a 1m bar only for a minute in which something traded, so a thin instrument's plane is full of holes — and because `derive_snaps` needs `minutes_per_bar` CONSECUTIVE bars, such an instrument otherwise yields almost no `5m/15m/30m` cells at all. Filling is INTERIOR only (never past either end of the window), so a dormant instrument grows no flat tail. Anything longer than the bound stays a hole: read-side nothing distinguishes a quiet market from a blind collector. The bound also keeps session boundaries unbridgeable (an overnight equity gap is ~1050 minutes, a weekend ~4300). Affects only `/api/candles`; `/api/candles/db` and `/api/candles/cache` stay literal and `as_of` time-travel reads are never filled. |
| `market_persist_extra` | Explicit extra instrument allowlist |
| `market_persist_exclude` | Explicit instrument denylist |

`MarketPersistPolicy` refreshes from settings and admin bus events, then
injects immutable allow/deny snapshots into publishers. Invalid edits are
rejected for that refresh cycle and the previous policy remains active.
Use `/api/market/cache/health` and `/api/market/coverage` to verify the
effective persisted universe.

Auto candle persistence includes every active non-paper, market-data-enabled
forex instrument with a USD leg. These conversion dependencies bypass
auto candle exclusions and do not require a scope grant. Explicit candle
mode controls its own allowlist. Publishers must still subscribe to the
pairs and receive candles for the converter to price them.

In Kraken Spot `trade_built` mode, a supervised history worker starts alongside
the live consumers and reconciles recent closed minutes for persisted, subscribed
instruments. A regular pass covers the last 719 minutes of a priority symbol and
the last 120 minutes of any other symbol. A sweep of the whole roster covers the
last 719 minutes of every symbol. A publisher running as its own process receives no
injected persistence policy; its live writes then persist every row, and the
worker covers the whole subscribed roster to match. Each pass visits at most
three symbols, with a five-second attempt bound and a twenty-second pass bound.
The typed `CatchupPolicy.priority_symbols` defaults to `XRP-EUR`, `EUR-USD`,
`BTC-EUR`, `BTC-USD`, `ETH-USD`, `ETH-EUR`, `USDC-EUR`, `USDC-USD`, `USDT-EUR`,
`USDT-USD`, `XRP-USD` and `SOL-USD`, restricted to the actual persisted subscription roster.
These pairs value wallets and convert currencies. Without a running strategy, each
of the twelve is visited at least once every six regular passes. The list is fixed
in code and is a minimum. In `trade_built` mode the publisher adds up to eight
persisted Kraken pairs that value what is held now: the spot pairs of open
positions, and the USD pairs of their quote currencies and of nonzero wallet
balances. Live accounts come before paper ones, and positions before balances. The set
is read at start, at most once a minute afterwards, and on a reconnect. A failed read
keeps the last set, and the feed never waits for it. With all eight, each pair is
visited at least once every ten passes. Pairs of running strategies share the same
two slots and make the rotation longer. A warning says when more than eight pairs
qualify; logs never name them. The first pass visits the first three priority symbols immediately. Later passes
reserve two rotating priority slots and one independent fair slot, reusing spare
capacity when either pool is small. The fair attempt comes first so an expired
pass budget cannot repeatedly skip it; pool cursors advance only when a symbol
actually begins work. Regular passes are spaced sixty seconds apart; reconnect
notifications coalesce and retain at least five seconds of spacing. These are
finite source policy bounds, not additional database settings.

The 719-minute lookback (`CatchupPolicy.priority_history_minutes`) is
the longest window that one native REST response returns. Minutes missed by a
failed request or a restart can be recovered while they remain within that
window, without a retry cursor or a backlog table. Older gaps stay outside
automatic recovery. For a running strategy symbol, the worker corrects false
zeros before filling gaps among the 60 source minutes of an hour interrupted
by a feed break. Only closed minutes are eligible. An interrupted hour with
changes takes priority until it is announced or 15 minutes have elapsed since
its close. If that hour needs no changes, an interrupted open hour can take
priority while the closed hour awaits publication. An attempt that writes
priority minutes leaves other gaps for later passes. Otherwise
work runs newest first in chunks of at most 100 minutes, still subject to the
five-second limit and live writer availability.

The fair slot of each regular pass cannot cover a large wildcard roster: 1,500
nonpriority instruments need at least 1,500 passes, far beyond the 120-minute
history window. The worker therefore starts with a sweep, and runs another after
every reconnect notification. A sweep visits every persisted, subscribed
symbol, strategy symbols first and the others in name order, pausing three seconds
(`CatchupPolicy.sweep_spacing_seconds`) after each attempt. A symbol whose attempt
times out, is deferred or fails for another passing reason gets one more visit
after the roster; a refused one does not. Each symbol uses its own window of 719
minutes ending at the latest closed minute. The window has to be this long
because a sweep can take longer than 120 minutes: after a restart on 2026-12-27
it needed 65 minutes for 45% of about 1,400 Spot pairs. The minutes lost in a
restart or a reconnect stay within the window of the last symbol, even when their
sweep has to wait for one that is still running. A sweep runs a
regular pass before its first request and again whenever the sixty-second pass
interval has elapsed, so the priority symbols, and a retry of a failed priority
attempt, do not wait for the sweep to finish. All requests stay serial. Each
symbol commits in short transactions that share the live writer's identity
gate; a one-second pause measurably delayed live candles, so the pause trades
sweep duration for live-write headroom. A reconnect during a sweep schedules a
new sweep after it. Intervals older than the window remain unavailable and need
separately reviewed recovery. Priority scheduling keeps the valuation pairs
prompt without silently expanding the request budget or claiming all wildcard
gaps healed.

The worker reads the full native REST OHLC fields, including VWAP and trade
count, and inserts genuinely absent minute keys with `source = native`. It also
corrects one kind of existing row. The live builder writes a flat synthesized
bar with zero volume and zero trades for a minute it believed had no trades.
When the native row for that minute reports trades and was acquired after the
zero version became known, the zero is replaced. The zero is not corrected if
any version of that minute has a source other than `synthesized`, a nonzero
volume, a nonzero trade count or an unknown trade count; the current bar must
also be flat. A native no-trade row or an unavailable minute leaves the zero
unchanged. The correction ends the zero version's knowledge interval
(`timestamp` to `known_to`) and inserts a native version under the same public
ID. An `as_of` read within the zero version's interval still returns the zero;
a read before any version became known still returns no row. Replaying
unchanged data creates no new version. Acquisition and write times are not
backdated to the candle's minute, which is its business time. An unfinished
venue entry, an unreturned minute, or history outside the bounded window stays
unavailable. No historical carried-close bars or synthetic trade counts are
introduced. The live builder resets its observation boundary on connection
breaks and keeps refusing unproven leading minutes, including a late first event
received after its minute elapsed.

Historical repairs normally stay off the live bus. When a feed break prevented
live publication, the repair worker announces the stored candle once if it
closed less than one timeframe and less than 15 minutes ago. A symbol's
catchup schedules higher-timeframe repairs only when an insertion or a zero
correction commits; a replay that changes nothing schedules no repairs, while
identity reservation retirement still runs. Each repair requires a complete set
of committed one-minute candles for the target candle's interval, and its
pending work is cleared only after the repair transaction's commit is
acknowledged. A complete window that holds a minute changed by catchup gets a
new pending repair object, so an attempt that had already read the old minute
cannot clear that request. Only windows whose minutes are all committed are
queued. Known limitation: if catchup corrects a minute while the live
aggregator is still building its window, or has sealed the window but not yet
given its live output an author timestamp, that live output retains the zero's
contribution. A later acknowledged catchup change for the same symbol can queue
a historical repair once all source minutes for that window are committed; the
stored synthesized candle is corrected only after that repair commits. The
repair transaction inserts an absent target or versions
an existing synthesized target; native and calculated targets remain unchanged,
and unchanged synthesized business values do not acquire a new version.
Whole-window reads expand to enclosing UTC days but remain
bounded to 2,880 source rows per symbol. Historical-only repairs use the normal
settle grace and require an exact full minute grid even before a new live
aggregator frontier exists. If an insertion or correction commits but its
acknowledgement is lost, replaying unchanged data schedules no repair, so an
affected higher-timeframe aggregate can remain stale until a later change
causes that window to be repaired. Older gaps and other incorrect existing rows
require a separate reviewed recovery.

### Publisher Micro-Batch

| Key                            | Default | Description                                       |
| ------------------------------ | ------- | ------------------------------------------------- |
| `write_buffer_flush_ms`        | `50`    | Flush age threshold in ms (cached at start)       |
| `write_buffer_candle_max_rows` | `100`   | Candle batch size trigger                         |
| `write_buffer_tick_max_rows`   | `500`   | Tick batch size trigger                           |
| `write_buffer_trade_max_rows`  | `500`   | Trade batch size trigger                          |

These settings are cached when the publisher starts and require a process
restart to take effect.

### Authentication

The JWT signing key and the CSRF signing key are NOT settings: both
are derived from `MASTER_PASSWORD` (purpose tags
`snapper-auth-token-signing-v1` / `snapper-csrf-token-signing-v1`).
Legacy `auth_secret_key` / `csrf_secret_key` rows in the settings table
are ignored and may be deleted.

| Key | Default | Description |
| --- | ------- | ----------- |
| `auth_algorithm` | `HS256` | JWT signing algorithm |
| `auth_access_token_expire_minutes` | `15` | Access token lifetime |
| `auth_refresh_token_expire_days` | `7` | Refresh token lifetime |
| `auth_refresh_token_expire_days_extended` | `30` | Reserved extended refresh token lifetime. `remember_me` is accepted by the login schema but is not currently wired through by `/api/auth/login`, so refresh JWTs use `auth_refresh_token_expire_days` and browser refresh cookies use a fixed 7-day Max-Age |
| `ws_token_ttl_seconds` | `900` | WebSocket token lifetime |
| `csrf_token_expire_minutes` | `60` | CSRF token lifetime |
| `session_secure` | `false` | Require HTTPS for session cookies |
| `session_same_site` | `lax` | Session cookie SameSite mode |
| `session_domain` | `""` | Session cookie domain override |
| `ui_origin` | `""` | Additional allowed UI origins for CORS and WS origin validation |

These settings are ordinary tunables with working defaults; none of
them are placeholders and none are refused at any `SNAPPER_ENV` value.
When `SNAPPER_ENV` is `production`, `prod`, or `staging`, the only
placeholder refused at startup is the development default for
`MASTER_PASSWORD` (checked in
`BootstrapSettingsLoader._validate_production_secret_defaults`), from
which the JWT and CSRF signing keys are derived.

## `.env.example` File

The block below mirrors the variables documented in
`.env.example` at the repo root. The inline comments are
abbreviated here for readability; the canonical version of the
file (with full per-variable rationale and rotation guidance)
lives in `.env.example` itself.

```bash
# Database connection
DB_URL=sqlite+aiosqlite:///./data/snapper.db
SNAPPER_ENV=development

# Encryption settings for sensitive data (API keys, secrets)
# IMPORTANT: Change this default in production!
MASTER_PASSWORD=snapper_default_master_password_v1

# Server settings
SERVER_HOST=0.0.0.0
SERVER_PORT=8000
SERVER_RELOAD=false
SERVER_API_ONLY=false
PROCESS_AUTOSTART_PROFILE=all
SERVER_PROXY_HEADERS=true
SERVER_FORWARDED_ALLOW_IPS=127.0.0.1,172.17.0.1

# Telemetry recording (pings, heartbeats, GET reads — high volume)
TELEMETRY_RECORDING_ENABLED=false

# ZMQ broker settings
ZMQ_BROKER_XSUB=tcp://127.0.0.1:7500
ZMQ_BROKER_XPUB=tcp://127.0.0.1:7501
# ZMQ_BROKER_BIND_XSUB=tcp://0.0.0.0:7500
# ZMQ_BROKER_BIND_XPUB=tcp://0.0.0.0:7501

# PostgreSQL pool clamps for multi-process feed deployments
# DB_POOL_SIZE=2
# DB_MAX_OVERFLOW=3
# Optional PostgreSQL connection-establishment timeout (seconds)
# DB_CONNECT_TIMEOUT_S=10

# Coordinator sharding (multi-instance trade-zmq / multi-worker uvicorn)
SNAPPER_COORDINATOR_INSTANCE_ID=0
SNAPPER_COORDINATOR_INSTANCE_COUNT=1
SNAPPER_COORDINATOR_OUTBOX_MAX_SCAN_ROWS=1000
TRADE_COMMAND_DISPATCH_TTL_S=30.0
POSITION_DUST_NOTIONAL_THRESHOLD=0.50
# PAIRED_EXECUTION_GUARD_ENABLED=false
# PAIRED_EXECUTION_ASSEMBLY_TIMEOUT_S=5.0
# PAIRED_EXECUTION_FILL_TIMEOUT_S=30.0

# Observability pipeline (system-metrics snapshotter)
SYSTEM_METRICS_INTERVAL_SECONDS=5
SYSTEM_METRICS_HISTORY_CAP=17280
SYSTEM_METRICS_DISK_FREE_WARN_BYTES=21474836480
SYSTEM_METRICS_DISK_FREE_CRIT_BYTES=10737418240
SYSTEM_METRICS_DISK_MOUNT_PATH=/

# AI-research trigger
AI_RESEARCH_TRIGGER_INTERVAL_SECONDS=1800

# AI-review maintenance
AI_REVIEW_MAINTENANCE_INTERVAL_SECONDS=60

# Market-data watchdog (silent-exchange alerting)
MARKET_DATA_WATCHDOG_DISABLED=false
MARKET_DATA_WATCHDOG_INTERVAL_SECONDS=60
MARKET_DATA_WATCHDOG_THRESHOLD_SECONDS=600
# MARKET_DATA_WATCHDOG_EXCHANGE_THRESHOLDS=
MARKET_DATA_WATCHDOG_LAG_THRESHOLD_SECONDS=180
MARKET_DATA_WATCHDOG_LAG_DURATION_SECONDS=120

# Incremental trade-integrity monitors (coordinator instance 0 only)
TRADE_INTEGRITY_MONITOR_INTERVAL_SECONDS=60

# Notify-sidecar durable drift-page recovery
PORTFOLIO_DRIFT_RECOVERY_INTERVAL_SECONDS=60
EXIT_UNSETTLED_REMINDER_SECONDS=900

# Retention policy framework
RETENTION_INTERVAL_SECONDS=3600
RETENTION_DISABLED=false
RETENTION_DRY_RUN=false
RETENTION_OUTPUT_DIR=data

# DB stats sampler (per-table row-count snapshots)
DB_METRICS_INTERVAL_SECONDS=60
DB_METRICS_DISABLED=false

# Publisher hot-path probes, disabled by default
# SNAPPER_TICK_PROBE=1
# SNAPPER_TRADE_PROBE=1

# Logging file override (unset keeps per-service data/log/<service>/<service>.log)
# SNAPPER_LOG_FILE=/tmp/snapper.log
```

## Accessing Configuration in Code

### Bootstrap settings (without database)

```python
from snapper.config.settings import get_settings

settings = get_settings()
db_url = settings.db_url
host = settings.server_host
```

### With database access

```python
from snapper.config.settings import get_settings_with_service

settings = get_settings_with_service(settings_service)
polygon_key = settings.polygon_api_key  # Decrypted from database
```

Wallet-scoped exchange credentials do NOT appear on `AppSettings`. They
are loaded by `CredentialResolver` during per-wallet executor startup:

```python
from snapper.config.credentials import CredentialResolver

resolver = CredentialResolver(repository)
envelope = await resolver.get_credentials(
    exchange="kraken",
    wallet_public_id="01975a8b-3c7d-7000-8000-0000000000a1",
)
# envelope == {"api_key": "...", "api_secret": "..."}
```

## Managing Settings via API

### List Settings

```http
GET /api/settings
GET /api/settings?category=api
GET /api/settings?category=api&as_of=2026-01-18T12:00:00Z
```

### Public Feature Flags

```http
GET /api/settings/features
```

This route does not require authentication. It returns the public
feature-flag projection used by the frontend, currently
`ai_integration_enabled`.

### List Categories

```http
GET /api/settings/categories
GET /api/settings/categories?as_of=2026-01-18T12:00:00Z
```

### Manage Push-Beta Gate

```http
GET /api/settings/push-beta/users
POST /api/settings/push-beta/users
X-CSRF-Token: <csrf_token>
Content-Type: application/json

{
    "type": "update_push_beta_users_command",
    "public_id": "<uuid7>",
    "session_id": "<client-session>",
    "sequence_id": 1,
    "timestamp": "2026-01-18T12:00:00Z",
    "payload": {
        "enabled": true,
        "user_public_ids": ["<user-public-id>"]
    }
}
```

The POST body replaces the full allowlist; it is not a merge.

### Set Setting

```http
POST /api/settings/{key}/set
X-CSRF-Token: <csrf_token>
Content-Type: application/json

{
    "type": "setting_update",
    "public_id": "<uuid7>",
    "session_id": "<client-session>",
    "sequence_id": 1,
    "timestamp": "2026-01-18T12:00:00Z",
    "payload": {
        "value": "new_value",
        "category": "system",
        "description": "optional description"
    }
}
```

### Remove Setting

```http
POST /api/settings/{key}/remove
X-CSRF-Token: <csrf_token>
Content-Type: application/json

{
    "type": "remove_setting_request",
    "public_id": "<uuid7>",
    "session_id": "<client-session>",
    "sequence_id": 2,
    "timestamp": "2026-01-18T12:00:01Z",
    "payload": {}
}
```

## Environment Configuration

The application always reads `.env` (`SettingsConfigDict(env_file=".env")` on `BootstrapSettingsLoader`); switch environments by editing the values in that file — notably `SNAPPER_ENV` — not by renaming it.

### Development

```bash
# .env — development values
DB_URL=sqlite+aiosqlite:///./data/snapper.db
SNAPPER_ENV=development
SERVER_HOST=127.0.0.1
SERVER_PORT=8000
SERVER_RELOAD=true
SERVER_PROXY_HEADERS=true
SERVER_FORWARDED_ALLOW_IPS=127.0.0.1
```

### Production

```bash
# .env — production values
DB_URL=postgresql+asyncpg://user:pass@db.example.com/snapper
SNAPPER_ENV=production
MASTER_PASSWORD=<strong_random_password>
SERVER_HOST=0.0.0.0
SERVER_PORT=8000
SERVER_RELOAD=false
SERVER_PROXY_HEADERS=true
SERVER_FORWARDED_ALLOW_IPS=127.0.0.1,172.17.0.1
```

### Docker

Variables can be passed via `docker-compose.yml`:

```yaml
services:
  snapper:
    env_file: .env
    environment:
      - DB_URL=postgresql+asyncpg://snapper:password@postgres/snapper
```

## Settings Encryption

Sensitive settings are encrypted with Fernet (AES-128-CBC + HMAC-SHA256):

1.  Salt is derived from `MASTER_PASSWORD` via SHA-256
2.  Encryption key is derived via PBKDF2-HMAC-SHA256 (100,000 iterations)
3.  Values are encrypted with Fernet and stored in database

If `MASTER_PASSWORD` changes, encrypted settings become inaccessible.
Use `snapper settings-rotate-encryption` to re-encrypt encrypted
settings rows before changing it. Wallet credential payloads use the
same master-password Fernet key but are not rewritten by that command;
rotate or recreate wallet credentials separately before changing
`MASTER_PASSWORD`.

## Configuration Validation

The system validates configuration at startup via the shared `.env`
allowlist check. The encrypt/decrypt round-trip is not a startup step;
it runs as part of the `snapper settings-rotate-encryption` command.

The allowlist is the union of `BootstrapSettingsLoader` aliases and
each subsystem's exported `ENV_VARS` set. Unknown keys fail startup
with suggestions, so typos such as `MASTER_PASWORD` do not silently
fall back to defaults. When adding a new env var, register it on the
owning module's `ENV_VARS` or add it as a bootstrap settings field.
Production-like `SNAPPER_ENV` values additionally reject placeholder
secret material so a typo cannot silently sign tokens or encrypt
settings with development defaults.
