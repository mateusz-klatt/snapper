# Snapper

[![Quality Gate Status](https://sonarcloud.io/api/project_badges/measure?project=mateusz-klatt_snapper&metric=alert_status)](https://sonarcloud.io/summary/new_code?id=mateusz-klatt_snapper)
[![Bugs](https://sonarcloud.io/api/project_badges/measure?project=mateusz-klatt_snapper&metric=bugs)](https://sonarcloud.io/summary/overall?id=mateusz-klatt_snapper)
[![Vulnerabilities](https://sonarcloud.io/api/project_badges/measure?project=mateusz-klatt_snapper&metric=vulnerabilities)](https://sonarcloud.io/summary/overall?id=mateusz-klatt_snapper)
[![Code Smells](https://sonarcloud.io/api/project_badges/measure?project=mateusz-klatt_snapper&metric=code_smells)](https://sonarcloud.io/summary/overall?id=mateusz-klatt_snapper)

Trading platform with market data collection, trade runtime, and backtester.
Supports Kraken (WebSocket; spot + futures + equities), Walutomat
(REST polling), and Polygon.io (REST) market data.

<a href="https://snapper.ch/">
    <img src="docs/assets/snapper-showcase.gif" alt="Snapper console tour: market data, linked instruments, historical navigation, and configuration" width="480" style="max-width: 100%; height: auto;">
</a>

A short tour of the [Snapper console](https://snapper.ch/): live market data,
linked instruments, historical navigation, and configuration.

## Quick Steps

For a local paper account with your own login, use a
[published Docker image](#start-with-a-published-image) or
[build the image locally](#start-a-local-paper-account). The developer setup
below uses shared demonstration passwords and belongs on an isolated development machine.

From a fresh checkout, initialize the public submodules first. The private
`proprietary` strategies/seed profiles and `data/polygon` historical cache are
optional and require separate repository access.

```bash
# One-time bootstrap (HTTPS also works without GitHub SSH credentials).
git -c url."https://github.com/".insteadOf=git@github.com: \
  submodule update --init frontend integrations/snapper-mcp integrations/snapper-delegate ios android
make system-deps
make setup
cp .env.example .env
make ui-setup

# Build the static UI so the FastAPI server can serve the dashboard at `/`.
make ui-build

# Initialize the database + seed dev data, then refresh the verified
# symbol mappings and underlying mappings.
make migrate-dev run-static

# Start the server
make run-server
```

`make run-static` and `make docker-run-static` refresh symbol mappings and
underlyings. The `docker-*` one-shot targets join the compose network
`snapper_snapper-internal` (override with `DOCKER_NETWORK=...`) so public
market-data calls go through the `snapper-egress` VPN pool. If that network
does not exist, make prints a warning and those calls fail closed. Live prices come from persisted candles or trades. To poll
whole-market snapshots for research, use `make research-market-snapshots` or
`make docker-research-market-snapshots`.

Open <http://localhost:8000/> and log in with the dev seed credentials —
the default values are defined in the bundled seed file
`src/snapper/data/seed/dev.toml` (`admin` / `change-me-after-first-login`);
maintainers with the proprietary submodule get
`proprietary/data/seed/dev.toml` via the three-tier seed lookup. Override
per-environment by editing the seed file before running `make migrate-dev`,
or rotate after first login via
`POST /api/auth/users/{user_id}/change-password` (self-service) or
`POST /api/auth/users/{user_id}/admin-reset-password` (admin reset).

The development profiles also declare an `auditor` demo account for global
read-only administration. It has no desk memberships or personal wallet grants;
its visibility comes from its role. Use the credentials in the selected seed
profile. Seeding an established database does not create a missing demo account;
provision it through the supported user administration API.

## Features

- **Market data collection** — Kraken (WebSocket; spot + futures +
  equities), Walutomat (REST polling), Polygon.io (REST)
- **Candle synthesis** — Multi-timeframe candle synthesis from the 1m base
    stream (in-process per-publisher rollups) with provenance tagging
    (`native` / `calculated` / `synthesized`), controlled by the `timeframes`,
    `candle_forward_fill`, and `persist_intermediate_candles` settings.
    `candle_minute_completion` additionally completes the base 1m plane on
    continuously-open trade-driven venues (Kraken spot in `trade_built` mode,
    Kraken futures), emitting a flat zero-volume bar for every minute the
    publisher observed the venue live and the instrument did not trade
- **Bounded Kraken outage recovery** — Trade-built Spot feeds insert missing
    closed native minutes while live ingestion continues, preserving full venue
    fields and actual acquisition time. A fixed three-request policy prioritizes
    the default dashboard pairs and rotates other persisted instruments fairly.
    It does not certify a large wildcard roster's continuity; older gaps and
    incorrect existing rows remain separate recovery work. See
    [market persistence configuration](docs/configuration.md#market-persist-policy)
    for the scheduling and historical repair boundaries
- **Egress routing** — Per-venue VPN egress routing via the WireGuard/SOCKS5
    `snapper-egress` sidecar. `feed_egress_enabled` loads publisher VPN
    routes. The API process loads its own pool from `egress_pool` for
    Kraken public REST. Public callers wait or receive a refusal by default
    when their pool has no usable public VPN. The direct opt-in is for dev
    hosts only.
    Private/executor traffic stays direct-first, with
    `private_fallback_route_id` used only when direct is unavailable. Kraken
    private mutations remain direct-only
- **Symbol correlation** — Underlying asset model linking instruments across
    exchanges (e.g., SPY, ESM6-CME, SPYX-USD-PERP all map to S&P 500).
    YAML-driven pattern matching, front-month rollover, contract ladder API
- **Trade runtime** — Facts-canonical live and paper trading with canonical
    Order and Execution facts, rebuildable Position and cash projections,
    dispatched via a durable outbox
- **Order-entry metadata** — Exact instrument discovery, venue-aware execution
    modifiers and explicit contract units; see [execution support](docs/order-execution.md)
    for current product and accounting boundaries
- **Strategies** — Framework for creating strategies based on RSI, MACD,
  cointegration, and TA-Lib indicators
- **ZeroMQ messaging** — Pub/sub architecture for market data and signals
- **Provenance and audit** — Every payload item carries `session_id` and
  `sequence_id` for gap detection. Control table (always-on) and telemetry
  table (toggleable) record all commands and operational events
- **Web dashboard** — FastAPI + React with real-time WebSocket
- **Native mobile clients** — [iOS with SwiftUI](https://github.com/mateusz-klatt/snapper-ios)
    and [Android with Kotlin and Jetpack Compose](https://github.com/mateusz-klatt/snapper-android),
    both using the same backend. The Android client provides wallet-scoped
    positions, balances and P&L, signals with CSV export, market discovery,
    live candle charts and related instruments, orders and fills, alerts, desks,
    account settings and system inventories. Manual orders, position actions,
    process controls and delegated AI-review decisions require permission checks
    and confirmation. Interface language synchronizes with writable backend accounts;
    country formatting and financial colors remain independent. Its README
    tracks the remaining iOS features and partial translations in 45 languages.
- **CLI** — Full system management via Typer CLI
- **Backtesting** — Strategy testing on historical data

## Authorization model

Capabilities are decided from the authenticated token's effective
permissions. A role is only a stable, named permission set used for account
management and display; application code does not use role rank to authorize
an action.

The `viewer` set is a read-only operator. It has the same read-side capability
coverage as an operator across market data and views, account state, operator-scoped
wallets and portfolio, orders, positions, signals, AI-review decisions, P&L
timeline and attribution, backtests, strategies, process state, health, AI
integration, and notifications. It cannot create or cancel orders, manage
positions, control processes or strategies, run backtests, manage AI
integration, or perform administrative mutations. It also cannot create
backtest comparisons or control runtime diagnostics. Wallet visibility follows
the union of wallets covered by the viewer's operator scope grants and active
personal wallet read grants, including when the viewer has no operator
memberships. Personal read grants authorize visibility only; trading remains
operator-scoped. Existing roles retain self-service account management and,
for position readers with trade-scope access, P&L anchor initialization.

The `auditor` set is a read-only administrator. It exposes the complete
administrative interface, settings, credential summaries and all wallets through
`read:all_scopes`, without impersonation or mutation permissions. Forms remain
inspectable with disabled saves. Password, account-preference and notification-device
changes are blocked; authentication and local display preferences remain available.
Auditor reads never initialize P&L anchors, and secret presentation is unchanged.

Global read scope is independently downscopable and never authorizes trading.
The existing `impersonate:operator` structural permission remains
non-downscopable for the `admin` named set. AI-delegate list and detail preserve
creator ownership for management tokens; read-only tokens use operator memberships
or, with global read access, see all active delegates including unbound ones.

See [Roles and Permissions](docs/api.md#roles-and-permissions) for every named
set and the token-downscoping rules.

## Quick Start

### Requirements

- Python 3.14+
- Poetry
- Node.js 26+ and pnpm 11+ (for frontend)
- Build tools for Python packages. The TA-Lib adapter uses TA-Lib when
  importable and falls back to pure Python indicators otherwise; install
  the native TA-Lib C library only if your local wheel build requires it.

### Installation

```bash
# Clone repository
git clone https://github.com/mateusz-klatt/snapper.git
cd snapper
git -c url."https://github.com/".insteadOf=git@github.com: \
  submodule update --init frontend integrations/snapper-mcp integrations/snapper-delegate ios android

# Install system dependencies
make system-deps

# Install Python dependencies
make setup

# Install frontend dependencies
make ui-setup

# Copy and configure environment variables
cp .env.example .env
```

### Configuration

Edit `.env` file:

```bash
# Database (SQLite dev, PostgreSQL prod)
DB_URL=sqlite+aiosqlite:///./data/snapper.db

# Deployment environment — production/prod/staging refuse the placeholder
# MASTER_PASSWORD (the only secret; all internal keys derive from it)
SNAPPER_ENV=development

# Settings encryption in database
MASTER_PASSWORD=your_master_password

# HTTP Server
SERVER_HOST=0.0.0.0
SERVER_PORT=8000
SERVER_RELOAD=false
SERVER_API_ONLY=false
SERVER_PROXY_HEADERS=true
SERVER_FORWARDED_ALLOW_IPS=127.0.0.1,172.17.0.1

# Telemetry recording (pings, heartbeats, GET reads)
TELEMETRY_RECORDING_ENABLED=false

# ZeroMQ broker
ZMQ_BROKER_XSUB=tcp://127.0.0.1:7500
ZMQ_BROKER_XPUB=tcp://127.0.0.1:7501

# Max command age before the outbox expires stale create/submit
# commands instead of publishing them (<= 0 disables)
TRADE_COMMAND_DISPATCH_TTL_S=30.0

# USD notional below which a position is dust. Quote notionals are
# converted with the portfolio FX candles. A missing rate skips the
# rule. Zero disables it. An exact zero quantity is not dust. A
# non-zero quantity that lot-rounds to zero is dust.
POSITION_DUST_NOTIONAL_THRESHOLD=0.50
```

### Running

```bash
# Initialize database and seed data
make migrate-dev

# Start server
make run-server
```

Two ways to bring up the dashboard:

- **Backend-served (production / single port).** Run `make ui-setup` +
  `make ui-build` to produce `frontend/dist/`, then start the
  server. The FastAPI app mounts the static UI at `/` only when
  `frontend/dist/` exists; the dashboard is then at
  `http://localhost:8000/`.
- **Vite dev server (hot reload).** Run `make ui-dev` in a separate
  terminal — Vite serves the dashboard at `http://localhost:3000/`
  with a backend proxy for `/api` and `/api/ws`. This does NOT
  produce `frontend/dist/`, so `http://localhost:8000/` will still
  return 404 for the UI until the build step is run.

CLI snippets below use bare `snapper` for readability. In this repository,
Makefile targets run the CLI as `.venv/bin/python -m snapper`; use that
form unless your virtual environment is activated or the Poetry console
script is already on `PATH`.

### Trade Runtime Dispatch

The trade runtime always uses durable, outbox-driven dispatch: commands
are persisted as `TradeCommand` rows and published by the outbox
dispatcher. On the accepted/fill paths, executor `VenueEvent`
persistence is fail-closed — a failed write raises before the
corresponding `orders.events.*` publish. An ambiguous submit failure
never fabricates a rejection: the executor verifies venue truth via
`find_order_by_client_id` and, when the venue cannot answer, parks the
order in the non-terminal UNKNOWN state — the engine holds its
in-flight guard, the recon loop re-verifies the order each cycle until
resolved, and the `order_unknown` notification rule alerts the
operator. "Ambiguous" covers any failure whose placement outcome is
unproven, not only a lost response: on Kraken Spot's ccxt path a venue
error ccxt could not classify (the bare `ccxt.ExchangeError` type)
takes the same verification route, while every classified subclass
still rejects immediately.

Replayed submits of an already-evidenced `client_order_id` (outbox
re-publishes after a crash between publish and the dispatched commit)
are dropped by a duplicate-submit guard; its durable venue-evidence
probe is fail-closed — a failed check drops the command rather than
risk double-placing a market order. Dispatch is also bounded by a
max-age TTL (`TRADE_COMMAND_DISPATCH_TTL_S`, default 30 s): the outbox
CAS-expires stale CREATED create/submit commands to EXPIRED instead of
publishing them, so an outage backlog cannot fire orders priced off
old signals. Cancels are exempt — expiring a stale cancel would strand
a live order. A submit refused by an open venue circuit breaker is
neither left ambiguous nor blind-retried: the executor records durable
breaker-open evidence (counted as duplicate-submit evidence), marks
the command FAILED, and publishes a rejection with reason
`circuit_breaker_open` so the engine releases its in-flight intent;
if any step fails, the order is parked and the reconciliation loop
reruns the disposition.

Kraken Futures uses [qualified native inventory](docs/order-execution.md#native-inventory-observations)
for startup recovery, periodic reconciliation and account position observation.
Missing, failed or stale source stays unavailable. Orders without their original
selected submission context stay parked; inventory does not authorize adoption
or financial corrections. Migration 0066 must run before the new executor starts.

A durable `live_trading_mode` kill-switch setting gates every
non-paper submit, read fresh per order by the executor interlock
(`src/snapper/messaging/executors/base.py`): only `enabled` proceeds,
`halted` blocks, `reduce_only` currently blocks like `halted`, and an
unreadable, missing, or invalid value fails closed as
`live_trading_mode_unavailable`. Paper venues — discriminated by the
executor's own venue, never the caller-supplied order mode — always
pass. A blocked submit runs a distinct interlock disposition: a
durable `order_interlock_blocked` terminal, then the command marked
FAILED, then a REJECTED publish so the engine releases intent — so a
frame replayed after the mode later flips to `enabled` can never
execute; if the disposition cannot complete, the entry is parked for
the reconciliation loop to rerun.

The [wallet-wide live halt](docs/operations.md#wallet-wide-live-halt) gives
the owner one stop for every live wallet and venue. The stop commits first, then
requests cancels for working orders. It keeps only those proven to reduce a position, such as
a stop-loss that the wallet covers. It never closes a position. While latched, the live order gates admit only proven
reductions, subject to the live mode interlock and existing caps.

Kraken spot exposure increases also require a [sealed loss anchor](docs/operations.md#automatic-live-loss-halt)
for the wallet and account. A confirmed loss of 50 EUR, or a lower admin
limit, triggers the same halt. The executor keeps sampling while halted.
Resetting the latch preserves the accumulated loss.

Private fill streams are supervised: a dead venue execution stream is
respawned with capped backoff, each respawn reconciles fills missed
during the dark window before resubscribing, and executor startup
recovery emits corrective fills for anything filled while the executor
was down instead of re-baselining to the venue's current cumulative.
Corrective fills carry venue-reported fees rather than fabricating
fee-less executions; when the venue's fee source is transiently
unavailable, the corrective is deferred for a bounded number of
reconciliation cycles before degrading to a fee-less emission with a
critical alert.
The same supervision wraps every executor core loop (order handling,
reconciliation, heartbeat): a died loop respawns with capped backoff,
and a persistent death streak escalates by crashing the executor so
the process launcher rebuilds a fresh instance. Executor heartbeats
report status derived from actual loop health — death streaks,
reconciliation progress, stuck in-flight commands — instead of a
hardcoded healthy, and an executor parked after exhausting its restart
budget is alerted through launcher-published synthetic error
heartbeats rather than vanishing silently.

Execution-plan decision events (`plans.decisions.*`) get the same
durability: each decision row the plan executor logs commits together
with an outbox row in one transaction, the plan executor publishes
immediately, and a background drain loop replays unsent rows with
capped exponential backoff after broker outages.

### Process-Managed Executors

Process-managed deployments run one executor per `(exchange, wallet)`
credential row. Bare `executor_<exchange>` process configs are templates
only; the launcher expands active `wallet_credentials` rows into
`executor_<exchange>_w<wallet_short>` instances, where `wallet_short` is
the last 12 lowercase hex characters of the wallet UUID7. Each instance
loads only its wallet credentials and filters incoming command frames by
`wallet_public_id`.

For live Kraken Spot credentials, see
[Kraken Spot API key permissions](docs/configuration.md#kraken-spot-api-key-permissions).

## System Overview

```mermaid
flowchart TB
    subgraph Presentation["Presentation Layer"]
        Dashboard["Dashboard React<br/>WebSocket + REST API Client"]
    end

    subgraph Server["Server"]
        FastAPI["FastAPI Server<br/>REST API + WebSocket + Static Files"]
        Bridge["ZMQ Bridge<br/>ZMQ ↔ WebSocket Translation"]
    end

    subgraph Messaging["ZeroMQ Messaging"]
        Broker["ZMQ Broker XPUB/XSUB<br/>Central Message Hub"]
    end

    subgraph Components["Components"]
        Feed["Feed Publisher"]
        Strategies["ZMQ Strategies"]
        Runtime["Trade Runtime<br/>Coordinator + Per-Symbol Engines + TradeService"]
        Executor["Order Executor<br/>Venue Adapter"]
    end

    subgraph Egress["Egress (egress_pool)"]
        EgressSidecar["snapper-egress Sidecar<br/>WireGuard / SOCKS5"]
    end

    Venues["Venues / Exchanges<br/>Kraken + Walutomat + Polygon.io"]

    Dashboard --> FastAPI
    FastAPI --> Bridge
    FastAPI -. "public REST reads" .-> EgressSidecar
    Feed --> Broker
    Feed -- "public feed" --> EgressSidecar
    EgressSidecar --> Venues
    Feed -- "direct fallback" --> Venues
    Executor -- "private direct-first" --> Venues
    Executor -. "configured private fallback" .-> EgressSidecar
    Strategies --> Broker
    Broker --> Strategies
    Runtime --> Broker
    Broker --> Bridge
    Broker --> Runtime
    Executor --> Broker
    Broker --> Executor
```

## CLI Commands

This is a quick command map, not the full inventory. Run
`.venv/bin/python -m snapper --help` or see [docs/cli.md](docs/cli.md)
for complete options and examples.

### Server and Infrastructure

```bash
snapper server              # Start FastAPI server
snapper broker              # Start ZMQ broker
snapper trade-zmq           # Trade runtime / coordinator (pass --instance-id + --instance-count for N>=2, see docs/operations.md)
snapper executor            # Standalone order executor helper
snapper feed                # Direct Kraken market data publisher helper
snapper feed-engine         # Dedicated feed container entrypoint
snapper notify              # Notification sidecar + durable drift-page recovery
snapper egress              # WireGuard + SOCKS5 egress sidecar entrypoint
```

### Database

```bash
snapper db-init             # Initialize schema
snapper init-paper          # Set up one administrator and a paper wallet after db-init
snapper db-upgrade          # Alembic migrations
snapper db-downgrade        # Rollback migrations
snapper db-seed             # Seed profile data
snapper retire-trade-projection-checkpoints --all  # Dry-run checkpoint retirement
snapper retire-accruals --wallet W --instrument I --accrual A  # Dry-run accrual retirement
snapper repair-cancel-targets --cancel C --output-dir D  # Dry-run stale cancel evidence repair
snapper repair-candles --source trades --exchange kraken --symbol S --start T --end T --output-dir D  # Dry-run 1m candle repair
snapper rebuild-synthesized-candles --repair-run R --run-records records.json --end T --output-dir D  # Dry-run higher-timeframe rebuild
```

### Configuration and Maintenance

```bash
snapper settings-rotate-encryption  # Rotate encrypted settings rows
snapper reconcile-symbol-aliases    # Close stale SCD2 alias rows
```

### Users

```bash
snapper init-admin          # Create admin user
snapper list-users          # List users
snapper reset-password      # Reset password
snapper caps-set --user USER --operator NAME --max-open-orders N
snapper live-wallet-release --wallet WALLET --client-order-id ID --operator USER --reason TEXT
snapper order-resolution-reset --wallet WALLET --exchange EXCHANGE --instrument INSTRUMENT --operator USER --reason TEXT
```

### Credentials

```bash
snapper token preflight --token-file PATH   # Read-only: would this credential still authenticate?
```

`preflight` answers, before a deploy that tightens token acceptance,
whether a live credential's hash still resolves to an active unrevoked
`access` row naming the same `jti` it was signed with. It accepts the MCP
bridge `--config=PATH` JSON envelope or a file holding the raw JWT, exits
`1` when the running server would reject the credential, and prints
neither the token nor its hash.

Run it on the deployment's own host, against the deployment's own `.env`:
it reads the JWT signing algorithm and the inventory row from that
database, and the signing key is derived from `MASTER_PASSWORD`, so a
foreign environment reports a false rejection on a credential that works.

### Local AI delegate PAT (for `@mateusz-klatt/snapper-mcp` bridge)

After `make dev-backend` is running and the seed has provisioned the `admin`
user (per `dev.toml`), mint a long-lived AI delegate PAT into a JSON file
the bridge consumes via `--config=PATH`:

```bash
snapper dev-mint-pat        # writes data/dev-pat.json (mode 0600)
```

Wire your `~/.claude.json` mcpServers entry once with the file path:

```json
"snapper-local": {
  "command": "node",
  "args": [
    "/path/to/snapper-mcp/dist/index.js",
    "--config=/path/to/snapper/data/dev-pat.json"
  ]
}
```

After running, in this order, (a) `rm data/snapper.db`, (b)
`make migrate-dev`, (c) `make dev-backend` (in a separate terminal —
it blocks the foreground with the live backend), and (d)
`snapper dev-mint-pat`, the
bridge picks up the refreshed token automatically — no manual edits to
`~/.claude.json` per DB wipe. CLI flags + environment overrides:

```text
--base-url URL        SNAPPER_DEV_BASE_URL          (default http://localhost:8000)
--admin-username USER SNAPPER_DEV_ADMIN_USERNAME    (default None → resolved from seed profiles, mcp then dev)
--admin-password PASS SNAPPER_DEV_ADMIN_PASSWORD    (default None → resolved from seed profiles, mcp then dev)
--output PATH         SNAPPER_DEV_PAT_OUTPUT        (default data/dev-pat.json)
--label LABEL                                         (default "Local Dev MCP")
```

The script drives production REST endpoints (`POST /api/auth/login` +
`POST /api/ai-delegates`) so the seeded delegate exercises the same code
path the AI Integration UI uses. Tokens never appear in stderr — HTTP
error bodies are passed through a JWT-shape redaction helper before
printing.

### Market Data

```bash
snapper update-kraken-symbols        # Sync Kraken symbols
snapper update-kraken-futures-symbols
snapper update-kraken-equities-symbols
snapper update-walutomat-symbols
snapper update-polygon-symbols       # Sync Polygon symbols
snapper update-underlyings           # Sync underlying asset mappings from YAML
snapper update-kraken-market-snapshot
snapper update-kraken-futures-market-snapshot
snapper update-kraken-equities-market-snapshot
snapper update-walutomat-market-snapshot
snapper polygon-backfill-aggregates  # Step 1: download history to CSV cache (no DB write)
snapper polygon-load-csv --all       # Step 2: load the CSV cache into the database
snapper polygon-backfill-grouped
snapper polygon-load-grouped-candles
snapper verify-candle-coverage
snapper plan-kraken-spot-trade-recovery --help  # Compare evidence with an offline snapshot
snapper import-kraken-spot-trades --help       # Preview or apply a verified trade import
snapper kraken-futures-backfill-candles
snapper kraken-equities-backfill-candles
snapper update-kraken-futures-funding-rates
snapper build-continuous
snapper archive --day 2024-01-15     # Export candle cache to CSV
snapper archive --from 2024-01-01 --to 2024-01-31 --exchange polygon
snapper archive --table ticks --day 2024-01-15 --exchange polygon
snapper archive --table candles-audit --day 2024-01-15 --closed-only --purge
snapper archive --table candles-audit --closed-only --timeframe 1m \
  --closed-since 2024-01-08T00:00:00Z --closed-until 2024-01-15T00:00:00Z --purge
snapper restore --table candles --dir data/archive/candles/polygon/BTC-USD/
snapper void-candles --instrument I --evidence writer_cessation=E --output-dir D  # Preview a guarded candle void
```

`void-candles` previews every active candle version of the selected retired Kraken instruments,
across all timeframes. Applying an approved preview requires its exact digest and explicit
confirmation; it closes versions under the candle writer fence and preserves their historical
values. See the [CLI reference](docs/cli.md#void-candles) for evidence, approval and recovery.
Candle archive restore preserves an existing version's `known_to`; its summary distinguishes
exact duplicates from versions skipped because that value differs.

### Backtests

```bash
snapper backtest-run
snapper backtest-list
snapper backtest-cancel
snapper backtest-rerun
```

See [docs/cli.md](docs/cli.md) for full options and examples.

## Strategies

Creating your own strategy:

```python
from snapper.strategies.base import BaseStrategy, StrategySignal, StrategyConfig
from snapper.strategies.decorators import register_strategy, create_strategy_process
from snapper.messaging.schemas.data import CandleData

@register_strategy("MyStrategy")
@create_strategy_process(
    process_name="my_strategy",
    default_config={
        "name": "my_strategy",
        "inputs": ["market.kraken.BTC-USD.candles.1h"],
        "outputs": ["BTC-USD"],
        "exchange": "paper",
        "params": {"threshold": 0.5},
    },
)
class MyStrategy(BaseStrategy):
    def __init__(self, config: StrategyConfig) -> None:
        super().__init__(config)
        self.threshold = self.params.get("threshold", 0.5)

    async def reset(self) -> None:
        """Clear any per-instrument indicator/state buffers."""

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        if some_condition:
            return StrategySignal(
                instrument=instrument,
                side="buy",
                strength=1.0,
                price=candle.close,
                reason="Condition met",
            )
        return None
```

`reset()` is abstract on `BaseStrategy` — every subclass must
implement it so the runtime can recycle per-instrument state on
restart / replay.

## Development

### Quality Gates

```bash
make check-all   # Full gate (backend + frontend + generated-type drift + 100% coverage)
make fix-all     # Automatic formatting and linting fixes
```

### Individual Steps

```bash
make fmt         # Check formatting
make lint        # Linting (ruff)
make typecheck   # Type checking (mypy)
make test        # Unit tests
make cov         # Tests with coverage (100% required)
```

Generated contracts are split by target: `make ui-gen-types` refreshes
frontend OpenAPI/WebSocket/Zod/entity/permission types,
`make ios-gen-types` refreshes Swift models, and `make ts-bridge` (or
`make bridge-regen`) refreshes the opt-in snapper-mcp bridge wire
contract.

### Native Android client

The public Apache-2.0 [Android client](https://github.com/mateusz-klatt/snapper-android#readme) is a separate native
application in the `android/` submodule. Open that directory in Android Studio
or use `make android-check` and `make android-build` with JDK 17 and Android SDK
37.1 / Build Tools 36.0.0 installed. Android build, unit tests, lint and debug
APK artifacts also run in the client's own GitHub Actions workflow. Its
[SonarCloud analysis](https://sonarcloud.io/project/overview?id=mateusz-klatt_snapper-android)
imports combined JVM/device coverage and checks the quality gate in that workflow.

The [Android release guide](https://github.com/mateusz-klatt/snapper-android/blob/master/RELEASING.md)
describes the manual workflow for unsigned bundles or signed bundles verified
against an upload-certificate pin. Google Play publication requires separate
account setup and credentials, plus successful native CI for the exact commit.

Use `http://10.0.2.2:8000` in the debug emulator, or an HTTPS origin for a
self-hosted backend. The Android README includes USB/ADB instructions for a
physical phone. Release builds require HTTPS. Optional backend Android push uses
a separate FCM FID registration contract; the APNs endpoint remains unchanged.
See [Android push configuration](docs/android-push.md) for explicit, disabled-by-default
server configuration and the remaining real-provider validation boundary.

Remembered Android sessions require Android 11 or newer, a secure screen lock,
and device authentication within the last five minutes. Otherwise, credentials
stay in memory and restarting the app requires signing in again.

### Deterministic P&L browser UAT

`scripts/pnl_uat_fixture.py` seeds a one-shot paper-only P&L scenario and
writes its credential-free browser manifest. It accepts the database URL
only through `DB_URL` and refuses non-PostgreSQL, non-loopback,
non-fresh/non-canonical OSS seed baselines, non-head, or
non-`snapper_pnl_uat_*` targets, as well as any active non-paper
credential.

Prepare a new disposable local PostgreSQL database at Alembic head with
the package-bundled OSS `dev` seed, then run:

```bash
export DB_URL='postgresql+asyncpg://<local-user>:<password>@127.0.0.1:5432/snapper_pnl_uat_<run-id>'
.venv/bin/python scripts/pnl_uat_fixture.py \
  --manifest /absolute/path/to/new-pnl-uat-manifest.json
```

The manifest path must not already exist. Fixture facts commit first;
six activation anchors are then created through the production service
in independent transactions. If anchor creation fails, discard the
database rather than rerunning the fixture. Use `--anchor` only for an
explicit non-future UTC minute; otherwise the script captures the
current UTC minute. This command is never suitable for a shared,
staging, or production database.

### Frontend

```bash
make ui-dev      # Vite development server
make ui-build    # Production build
make ui-lint     # ESLint
make ui-format   # Prettier
```

## Docker

### Start with a published image

Save [docker-compose.public.yml](docker-compose.public.yml) in a new directory.
Use the versioned image reference or digest provided for that version. With Docker
Compose and OpenSSL installed, open a terminal in that directory and run:

```bash
read -r -p 'Published Snapper image reference: ' image
umask 077
(set -C && test -n "$image" && key=$(openssl rand -hex 32) && \
  printf 'SNAPPER_IMAGE=%s\nMASTER_PASSWORD=%s\n' "$image" "$key" > snapper.env)
```

Keep `snapper.env` private and back it up separately from the database. Once
the file is ready, pull the image and set up the paper account:

```bash
docker compose --env-file snapper.env -f docker-compose.public.yml pull
docker compose --env-file snapper.env -f docker-compose.public.yml run --rm snapper db-init
docker compose --env-file snapper.env -f docker-compose.public.yml run --rm snapper init-paper
docker compose --env-file snapper.env -f docker-compose.public.yml up -d
```

At the hidden prompts, choose and confirm a unique password for `admin`.
`init-paper` creates one simulated wallet and leaves live trading halted.
Open <http://localhost:8000/> and sign in as `admin`. Then
[try a simulated order](#try-a-simulated-order).

Keep the same installation directory, Compose volume and `MASTER_PASSWORD`
when restarting or upgrading. To stop the service while retaining the database,
run `docker compose --env-file snapper.env -f docker-compose.public.yml stop`.

Maintainers run **Publish public Docker image** manually from `master` with a
version and full source commit. Leave **Push to GHCR after validation** cleared
to rehearse. For the one-time setup, configure the separate GHCR package with
granular access, disable repository inheritance, and leave the source repository
without an Actions write grant. Grant package write access to the release
credential's identity. Set `SNAPPER_PUBLIC_GHCR_USER` and the secret
`SNAPPER_PUBLIC_GHCR_TOKEN` in the `public-image-publish` environment and restrict
that environment to deployments from `master`. Keep those credentials scoped to
the environment so branch workflows cannot use them.
[GitHub package access documentation](https://docs.github.com/en/packages/learn-github-packages/configuring-a-packages-access-control-and-visibility)
[GitHub deployment environment documentation](https://docs.github.com/en/actions/how-tos/deploy/configure-and-manage-deployments/manage-environments)

Before each approved publication, the repository owner sets
`SNAPPER_PUBLIC_RELEASE` to `<version>@<commit>` for the current `master` commit.
Route version writes through this workflow. It refuses an existing version and
verifies the same digest anonymously on `amd64` and `arm64` after the push.
GitHub initially creates new packages as private. After making the new package
public, re-run only the failed public smoke jobs and wait for both before
announcing the release.
[GitHub Container registry documentation](https://docs.github.com/en/packages/working-with-a-github-packages-registry/working-with-the-container-registry)

### Start a local paper account

Build from the public checkout with the public submodules initialized as
described in [Quick Steps](#quick-steps). If you already have the image,
skip the build and set `IMAGE` to its local name.

```bash
IMAGE=snapper:local
docker build -t "$IMAGE" .
```

In an empty directory outside the checkout, generate an encryption key once.
Keep the resulting file private and back it up separately from the database.
Use a new volume for this installation.

```bash
umask 077
(set -C && key=$(openssl rand -hex 32) && printf 'MASTER_PASSWORD=%s\n' "$key" > snapper.env)
docker volume create snapper-paper
docker run --rm --env-file snapper.env -v snapper-paper:/app/data "$IMAGE" db-init
docker run --rm -it --env-file snapper.env -v snapper-paper:/app/data "$IMAGE" init-paper
```

Choose and confirm the password for `admin` at the hidden prompts.
[`init-paper`](docs/cli.md#init-paper) creates the account, its default operator
and one simulated wallet together. Skip `init-admin` and `db-seed` for this setup.
Live trading starts halted. You do not need exchange credentials.

```bash
docker run -d --name snapper-paper --env-file snapper.env -v snapper-paper:/app/data \
  -e PROCESS_AUTOSTART_PROFILE=local -p 127.0.0.1:8000:8000 "$IMAGE" server
```

Open <http://localhost:8000/> and sign in as `admin`. Check that the only wallet
is `paper`. The `local` profile skips automatic startup of market data publishers,
symbol updaters and delegate runners. It controls which processes start and
leaves trading permissions unchanged. The database starts without market
history. Simulated results do not predict live performance. Live orders can
lose real money.

Use `docker restart snapper-paper` to restart. Keep the same volume and
`snapper.env` when replacing the container. Never regenerate the encryption key
or repeat the account setup during an upgrade.

### Try a simulated order

On the fresh installation, open Positions and load the paper wallet's USD
P&L before trading. This establishes the starting point for the chart.
In Orders, use the new order form and check that the wallet says **paper**.
Choose Kraken as the price source, BTC-USD and a limit buy of 0.0001 at
50,000 USD. Wait for the full execution before selling the same quantity
with a limit of 51,000 USD. Check both executions and fees in the history.

These are synthetic test prices. The paper simulator fills a priced order
at its limit. Market orders need a recent reference price, which a fresh
offline database lacks. To exercise historical data independently, run
the [offline backtest](docs/cli.md#offline-backtest-in-docker).

### Developer builds and Compose

```bash
make docker-build-dev    # Build dev image (backend + caddy binary baked in)
make docker-build-prod   # Build production image
make docker-migrate-dev  # Initialize and seed the Docker SQLite database
make docker-run          # Run container
make docker-stop         # Stop containers
```

Or with docker compose:

```bash
make docker-migrate-dev
docker compose up -d
```

Make's Docker targets fall back to `IMAGE_NAME:IMAGE_TAG` for local work.

### Upgrading a Docker deployment

Keep the existing data volume and runtime environment. Export one full
`SNAPPER_IMAGE` reference for the migration and all Snapper services. In
production, prefer a `name@sha256:…` digest and record the prior digest for
rollback. Preflight expects the image's `org.opencontainers.image.revision`
label to match the checkout's build revision. Export `SNAPPER_EXPECTED_REVISION`
with the release's revision label when the checkout differs from the image,
including when local changes would add `-dirty` to the checkout revision.

The API and strategy services each mount
`${SNAPPER_STRATEGIES_DIR:-./proprietary}/src` read-only. Their `PYTHONPATH`
entries are `/app/proprietary-strategies/src` for `snapper` (schema discovery)
and `/app/proprietary/src` for `snapper-strategies` (execution). Custom Compose
files need those mount targets and `STRATEGY_EXTRA_PACKAGES=strategies`. If an override
mounts a separate strategies checkout at either parent path, export
`SNAPPER_STRATEGIES_DIR` with the path to that checkout and remove the parent
binds from the override. Keep the other override settings. Production preflight
requires a readable, traversable `src` directory. For a deployment with only
bundled strategies, point `SNAPPER_STRATEGIES_DIR` at a directory with an
intentionally empty `src`.

For an initialized database, run the schema-only upgrade with the selected
image. Replace the digest placeholder with the release digest.

```bash
export SNAPPER_IMAGE='klattm/snapper@sha256:<release-digest>'
docker pull "$SNAPPER_IMAGE"
make docker-release-preflight
make docker-upgrade-prod
docker compose up -d --no-build --pull never
```

Preflight checks the resolved image, CLI and source-only mounts without writing
to the database or deployment data. It rejects leftover parent strategy binds
and seed profiles under the shared runtime data mount, where they could shadow
the intended profile. Preflight inspects existing named data volumes read-only.
The migration targets inherit the `snapper` service's database environment and
data mounts, including Compose overrides.
After startup, compare the Snapper service image IDs with the pulled image,
check that the database reached the expected schema, and confirm strategy
discovery in the API and strategy service logs. For rollback, select the prior
digest and its expected revision, and use a database schema compatible with
that image. Pull and verify that digest before recreating the services.

For intentional bootstrap, set `SNAPPER_SEED_DIR` to the directory containing
the complete `prod.toml`, outside the shared `./data` volume. The default is
`./proprietary/data/seed`. Use
`make docker-migrate-prod` in place of `make docker-upgrade-prod`. It runs
`db-seed --profile prod --check`, `db-init`, and `db-seed --profile prod` on
the same image. The profile directory is mounted read-only for the one-shot
seed commands. The container user (UID 888 in production) needs directory
traversal and file read access. Use the same image and profile for one-shot
seed readers such as [`android-push-apply`](docs/android-push.md#activation-and-replacement).

The image can run with bundled strategies alone. Startup logs report when
extra strategy packages are unconfigured or unavailable.

### Compose topology

The compose stack runs seven application services on the internal
`snapper-internal` bridge network, all from the **single image** selected by
`SNAPPER_IMAGE` (`klattm/snapper:latest` by default). The image bundles the
Python runtime and the Caddy binary. Each service overrides `entrypoint` /
`command` to launch the right process. The optional `postgres` service is gated
behind the `dev` compose profile. A separate runner-only delegate canary is gated
behind the `delegate` profile and is not part of the default stack.

- `snapper-broker` — dedicated ZeroMQ XPUB/XSUB broker container
  (`command: ["broker", "--xsub", "tcp://0.0.0.0:7500", "--xpub",
  "tcp://0.0.0.0:7501"]`, `expose: 7500/7501` internally). Every other
  service connects to it via `tcp://snapper-broker:7500/7501`, so
  restarting the backend no longer bounces the bus.
- `snapper` — FastAPI backend, strategy/process control, and
  non-publisher runtime processes. `PROCESS_AUTOSTART_PROFILE=api`,
  `ZMQ_BROKER_EMBEDDED=false` (the dedicated broker container owns the
  bus), `command: ["server"]`, `expose: 8000` internally.
- `snapper-feed` — dedicated market-data publisher container.
  `PROCESS_AUTOSTART_PROFILE=feed`, `command: ["feed-engine"]`; it
  connects to the broker via `tcp://snapper-broker:7500/7501` and
  uses reduced DB pool settings so publisher subprocesses do not
  overrun PostgreSQL connection limits.
- `snapper-strategies` — dedicated strategies container
  (`PROCESS_AUTOSTART_PROFILE=strategy`, `command: ["strategies-engine"]`).
  Runs role-STRATEGY processes THREAD-mode with the same boot scope
  enforcement and watchdog they had in the backend. Both services mount the
  configured strategies checkout's `src` directory read-only and import
  `STRATEGY_EXTRA_PACKAGES` so out-of-tree strategies register. The backend sets
  `STRATEGIES_EMBEDDED=false` so the same strategy can never run twice.
- `snapper-egress` — WireGuard + SOCKS5 sidecar for outbound publisher
  traffic. `command: ["egress"]`, `cap_add: NET_ADMIN`, kernel module bind.
- `snapper-notify` — alert-rule evaluator and notification sidecar
  (`command: ["notify"]`). Subscribes to the rule registry's ZMQ
  prefixes (heartbeats, order events, committed portfolio-drift lifecycle),
  evaluates the alert rules,
  records `alert_events`, republishes `alerts.{user}.{type}` for the
  WebSocket bridge, and fans deliveries out to APNs using the
  `apns_*` settings, plus optional FCM FID delivery from the encrypted
  `android_push_credentials` database setting. FCM-only startup can disable APNs without
  requiring APNs credentials. Without this container the ENTIRE alert chain is
  dark — no alert rows, no UI alerts, no push. The process supervises its
  receive and retry workers, awaits their cleanup on shutdown, and propagates
  unexpected worker failure to the configured container restart policy.
- `snapper-delegate` — optional runner-only Python PID1 from the
  [snapper-delegate](https://github.com/mateusz-klatt/snapper-delegate) submodule
  at `integrations/snapper-delegate/`, under the `delegate` profile.
  This no-egress increment is deliberately inert:
  `network_mode: none`, no coordinator, DB, broker, Docker socket,
  source-tree bind mount, full `data/` mount, secret mount, or host port.
  It runs as `888:888` on a read-only root filesystem with all
  capabilities dropped, a no-exec temporary filesystem, fixed resource
  limits, and only `data/log/delegate/no-egress` mounted at its model log
  path. The host log directory must already exist and be writable by
  UID/GID 888; Compose will not create it. Missing configuration or
  secret files leaves the PID1 safely idle. This profile does not enable
  a vendor request or any network path.
- `snapper-web` — Caddy serving the React SPA from `/srv/dist` and
  reverse-proxying `/api/*`, `/api/ws`, `/api/mcp`, `/docs`, `/redoc`,
  `/openapi.json` to `snapper:8000`. `entrypoint: ["/usr/bin/caddy"]`,
  `command: ["run", "--config", "/etc/caddy/Caddyfile"]`. Owns the host
  `127.0.0.1:8000:8000` bind.

Every listed application service is `restart: unless-stopped` so it comes
back automatically after a host reboot (assuming
`systemctl is-enabled docker` returns `enabled`). Services explicitly stopped
via `docker compose stop` stay stopped.

### Targeted restarts (no tick-stream drop)

Restart targets recreate containers from the selected local image. Keep
`SNAPPER_IMAGE` exported for a pinned deployment. Rebuild explicitly first
if you need new code baked in for a developer build.

```bash
# Build (explicit, when you want new code in the image):
make docker-build-dev    # caller UID (host user)
make docker-build-prod   # UID 888 (matches log file ownership)

# Recreate containers (uses current image, no rebuild):
make restart-frontend    # Recreate Caddy sidecar [does NOT touch backend]
make restart-backend     # Recreate backend [API/trade-runtime interruption; feed and broker stay up]
make restart-all         # Recreate full stack [drops ticks]

# Common idiom — build + restart in one shot:
make docker-build-prod restart-backend
```

`make restart-frontend` is the fast path for shipping UI changes
without restarting publishers. Only the Caddy container is recreated;
WS clients must reconnect, but the backend snapper container's
PID is unchanged and the Kraken / Walutomat tick streams continue
uninterrupted.

**Footgun**: a plain `docker compose up -d` (without `--no-deps`)
follows `depends_on` edges and may recreate the backend too. Use the
targeted Makefile commands for selective restarts, and reserve
`docker compose up -d` for full-stack restarts when both should
restart anyway.

## Documentation

Detailed documentation in [docs/](docs/) directory:

- [Architecture](docs/architecture.md) — System structure and layers
- [Configuration](docs/configuration.md) — Environment variables and settings
- [CLI](docs/cli.md) — Full command documentation
- [Strategies](docs/strategies.md) — Creating trading strategies
- [Backtesting](docs/backtesting.md) — Backtest engines and artifacts
- [API](docs/api.md) — REST API and WebSocket
- [Messaging](docs/messaging.md) — ZeroMQ architecture
- [Operations](docs/operations.md) — Multi-instance coordinator runbook
- [Observability](docs/observability.md) — Process, notification, retention, and DB table metrics surface
- [AI integration](docs/ai-integration.md) — MCP endpoint and AI service-principal tokens
- [Development](docs/development.md) — Developer guidelines (incl. [Internationalization](docs/development.md#internationalization))
- [Paired execution](docs/paired-execution.md) — Multi-leg guard operator runbook
- [Egress](docs/snapper-egress.md) — WireGuard + SOCKS5 egress sidecar runbook

Regenerate `frontend/public/snapper.pdf` with `make docs-pdf` before building
the frontend bundle. The PDF belongs to the frontend submodule; publish its
commit there before updating the parent repository's frontend gitlink.

## License

Original code and documentation are licensed under the
[Apache License, Version 2.0](LICENSE). See [NOTICE](NOTICE) for attribution.
Third-party components, including the official CCXT distribution, retain their own
licenses. Each submodule has its own licensing terms; cached market data is not
covered by this license.

Revisions through the `last-mit` tag were released under MIT. Subsequent revisions
use Apache-2.0 for original work; earlier MIT grants remain valid.
