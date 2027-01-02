# Operations runbook — multi-instance trade coordinator

The trade runtime supports static-hash shard partitioning. At
`SNAPPER_COORDINATOR_INSTANCE_COUNT=1` (the default) a single
`TraderCoordinator` owns every shard. Scaling to `N >= 2` deploys
multiple coordinators against the same DB and ZMQ broker, each
owning `~1/N` of the shards deterministically via SHA-256 of the
shard key.

This document covers operating the N-instance trade runtime:
scale-up, scale-down, and crash recovery. It is intentionally
opinionated about systemd because systemd template units are the
stable recipe. A contract for alternative orchestrators (Docker
Compose, Kubernetes, Nomad) is also specified so operators can
adopt them with empirical verification.

## Prerequisites: systemd template unit

All subsequent recipes assume a template unit
`snapper-trade-zmq@.service` that consumes `%i` as the instance id:

```ini
# /etc/systemd/system/snapper-trade-zmq@.service
[Unit]
Description=Snapper Trade Coordinator (instance %i)
After=network.target snapper-broker.service

[Service]
Type=simple
User=snapper
EnvironmentFile=/etc/snapper/coordinator.env
Environment=SNAPPER_COORDINATOR_INSTANCE_ID=%i
ExecStart=/opt/snapper/bin/snapper trade-zmq
Restart=always
RestartSec=2

[Install]
WantedBy=multi-user.target
```

With this template, `snapper-trade-zmq@0.service` and
`snapper-trade-zmq@1.service` are distinct systemd units with
separate cgroups and separate journal streams on the same host.
Per-instance PID is queried via
`systemctl show -p MainPID snapper-trade-zmq@0.service`.

`/etc/snapper/coordinator.env` holds the shared bootstrap env,
including `SNAPPER_COORDINATOR_INSTANCE_COUNT=2` during N=2
operation:

```bash
DB_URL=postgresql+asyncpg://snapper:...@db.internal/snapper
SNAPPER_ENV=production
ZMQ_BROKER_XSUB=tcp://broker.internal:7500
ZMQ_BROKER_XPUB=tcp://broker.internal:7501
MASTER_PASSWORD=...
SNAPPER_COORDINATOR_INSTANCE_COUNT=2
```

`SNAPPER_ENV=production` (also `prod` / `staging`) arms the
placeholder-secret gate: every process loading this env file —
coordinators included — refuses to start while `MASTER_PASSWORD` is
unset or still the development placeholder
(`snapper_default_master_password_v1`); `BootstrapSettingsLoader`
raises `ValueError` naming the variable before anything binds. That is
the whole gate: the JWT, CSRF, and control-plane signing keys are all
DERIVED from the master password (one-root-secret model,
`src/snapper/infrastructure/security/kdf.py`), so no separate secret
rows exist to validate. Remediation: set a real `MASTER_PASSWORD` in
the env file before flipping `SNAPPER_ENV` to a production-like value.

Rotating `MASTER_PASSWORD` (change the `.env` value, rebuild/restart):

- Derived keys (JWT, CSRF, command signing) change in each process when it
  restarts with the new value. Recreate all participating containers with the
  same environment; Compose does not switch the fleet atomically, and old-key
  and new-key processes cannot verify each other's signatures.
- Every session/JWT is invalidated: all users re-log-in, and MCP
  delegate long-lived tokens MUST be re-minted (they are signed with
  the derived auth key).
- CSRF cookies refresh transparently on the next page load.
- Fernet-ENCRYPTED rows do NOT re-encrypt themselves: run
  `snapper settings-rotate-encryption` for settings rows FIRST, and
  recreate wallet credentials separately (they share the Fernet key
  but are not rewritten by that command) — see `.env.example` for the
  step-by-step order.
- Android preview keys share the Fernet key too and are not rewritten. Affected
  devices receive the generic hint until **Alert previews** is turned off and on
  again in the app.

`SNAPPER_COORDINATOR_INSTANCE_COUNT >= 2` requires a PostgreSQL
`DB_URL`. On a SQLite backend the coordinator refuses to start with a
count above 1, raising `ValueError` before any signal is dispatched:
SQLite compiles `SELECT ... FOR UPDATE` to a plain SELECT, so
cross-instance row claims cannot serialize — use PostgreSQL for
multi-instance deployments. A single-instance SQLite coordinator
starts but logs a writer-concurrency warning.

## Scale up N=1 → N=2 (systemd)

```bash
# 1. Edit /etc/snapper/coordinator.env — set SNAPPER_COORDINATOR_INSTANCE_COUNT=2.

# 2. Stop the currently-running single-instance coordinator.
sudo systemctl stop snapper-trade-zmq@0.service

# 3. Verify graceful shutdown.
sudo systemctl status snapper-trade-zmq@0.service | grep -E "Active:|Main PID:"

# 4. Start both instances.
sudo systemctl start snapper-trade-zmq@0.service
sudo systemctl start snapper-trade-zmq@1.service

# 5. Verify both are live.
sudo systemctl is-active snapper-trade-zmq@0.service  # expect: active
sudo systemctl is-active snapper-trade-zmq@1.service  # expect: active
sudo journalctl -u snapper-trade-zmq@0.service -n 20 | grep "instance 0/2"
sudo journalctl -u snapper-trade-zmq@1.service -n 20 | grep "instance 1/2"
```

## Scale down N=2 → N=1 (systemd)

```bash
# 1. Stop BOTH coordinator instances first — full cutover is required.
sudo systemctl stop snapper-trade-zmq@0.service
sudo systemctl stop snapper-trade-zmq@1.service

# 2. Verify nothing remains.
sudo systemctl list-units 'snapper-trade-zmq@*' --state=active --no-legend
# (expect empty output)

# 3. Edit /etc/snapper/coordinator.env — set SNAPPER_COORDINATOR_INSTANCE_COUNT=1.

# 4. Start instance 0 only.
sudo systemctl start snapper-trade-zmq@0.service
```

## Why full cutover is required

Scale up and scale down both require stopping ALL old-N
coordinators BEFORE starting any new-N coordinator. Overlapping
old-N and new-N instances is the failure mode to prevent.

**Scenario: improper restart with overlap.** If an operator skipped
the cutover step and left instance 0 running as `count=1` while
starting instance 1 as `count=2`:

- Instance 0 believes it owns ALL shards (count=1 → every `owns()`
  returns True).
- Instance 1 believes it owns shards where `hash(shard_key) % 2 ==
  1`.
- Both coordinators dispatch the same `TradeCommand` for shards
  where `hash() % 2 == 1` → duplicate venue orders OR a race on
  `status='created' → 'dispatched'`.

The `~10s` dispatch pause for owned shards during the cutover
window is the explicit no-HA trade-off. HA was excluded from
scope by design.

## Coordinator failure and shutdown

The required signal receiver is supervised together with the coordinator's
background workers. An unhandled receive, validation or handler error, or an
unexpected receiver exit, fails the owning run. Check its failure and the
configured process restart policy when intake stops. Receiver failure initiates
the owner's shutdown instead of silently leaving its sibling workers running.

Shutdown cancels and awaits owned workers before releasing the coordinator's
private socket contexts. The same cleanup applies to partial startup and
recovery failures. Concurrent stop callers join that shutdown, and a later
stop does not repeat successful cleanup. If context destruction failed, later
stop reports the retained cleanup failure without automatically retrying it.
An earlier operational failure remains the primary run error. Zero socket
linger does not provide a hard deadline for native resource teardown.

No message replay or independent receiver restart is performed by this
cleanup. The systemd and application process-manager restart policies retain
their existing roles; a replacement coordinator performs its ordinary
startup recovery before receiving signals.

The API container probes `/api/health` directly with curl. Its connection budget
is one second and its total request budget is two seconds, within Docker's
three-second healthcheck timeout. The probe runs without a shell wrapper so
curl is the process Docker supervises. A timeout reports an unhealthy probe;
it does not diagnose the cause of an unresponsive API or automatically restart
the container.

## Crash recovery (systemd)

If instance K crashes:

```bash
# 1. Diagnose.
sudo journalctl -u snapper-trade-zmq@1.service -n 100 --no-pager

# 2. Check whether Restart=always brought it back.
sudo systemctl is-active snapper-trade-zmq@1.service

# 3a. If active: confirm the coordinator resumed with its original ownership.
sudo journalctl -u snapper-trade-zmq@1.service -n 200 | grep "instance 1/2"
sudo journalctl -u snapper-trade-zmq@1.service -n 200 | grep "recovery complete"

# 3b. If inactive (Restart=always gave up): manually restart.
sudo systemctl restart snapper-trade-zmq@1.service
```

During the outage window, shards owned by the crashed instance
pause until the coordinator comes back. Typical outage is under
10s if `Restart=always` is configured.

Recovery rebuilds engines from:

1. Checkpoints (carry `shard_key` directly, filtered by ownership).
2. Live executions (filtered by recovered shard_key; paper rows
   are EXCLUDED under N>1 because `ExecutionRow` has no
   `strategy_tag`).
3. Active orders (same treatment as executions).

Under N>1 paper mode, state that never produced a checkpoint is
not recovered by the restarted coordinator. Paper strategies that
need to survive restart MUST persist checkpoints.

## REST orders with `wallet_public_id` under N>1

REST manual orders are supported under N>1. `POST /api/orders`
uses the same `compute_shard_key(...)` helper as the signal engine,
executor, and MCP manual-order path. When `wallet_public_id` is
non-empty, the shard key includes the `.w{wallet_short}` segment;
REST manual orders pass `strategy_tag=None`, so they do not add the
paper strategy segment.

The route writes that shard key to both `execution_plans` and
`trade_commands`, inserts the command with `ownership=None` so any
API worker may accept the request, and lets the trade coordinator
outbox ownership filter decide which instance dispatches it. During
outbox publish, the coordinator creates or reuses an engine matching the
command's exact shard and full wallet before registering
`client_order_id -> shard_key`, so the N>1 CID guard accepts the
venue ACK/fill/cancel events only on the owning coordinator.

A fill without an owning engine quarantines new order execution and position
projection for its exchange/instrument until restart recovery replays durable
fills. Other instruments remain available. Contradictory shard or wallet
ownership still fails global certification; cancels remain available for repair.
Shards with a recorded startup recovery failure also refuse new execution;
creating a manual owner cannot replace their uncertified position with flat state.

If the trader runs in the API's process, the `status` of `GET /api/health` shows
such a refusal of live orders: `error` when it refuses every order, `warning`
when it refuses single markets. The HTTP code stays 200, so Docker keeps the
container healthy.

The trader sends one alert per start and cause while it refuses live orders this
way. If it refuses every order, or a fill had no owner, the alert goes to the
owners of all live wallets and to everyone who may reset a live halt. If the
recovery of one live market failed, it goes to the owners of that wallet and to
the same resetters. A refused paper market is only logged.

If a live executor gets a fill that matches no order and is not booked, the
owners of that wallet and the same resetters get "Kraken filled an unknown
order": unless somebody traded there by hand, compare the position with Kraken.
The text says what was true when it was sent. After a lost answer the
reconciliation can still book the fill a few minutes later.

Restart recovery can restore a filled manual spot position from persisted
executions or fully attributed venue fill events. It does not submit another
order, close the position, or replace missing or corrupt execution evidence.
Plan recovery does not backfill a manual plan's status from previously missed
fill or expiry events; position recovery and plan lifecycle recovery are separate.

For manual orders, provide a wallet or omit the field to use the existing
single-accessible-wallet resolution for the requested mode. Explicit blank
values are rejected. Fresh command writes require a nonblank resolved wallet;
the shard helper's legacy empty-wallet support does not permit unscoped new
commands. Signal-driven paper orders may still add a `strategy_tag`; REST
manual orders intentionally do not.

## Non-systemd deployments (contract)

The operational recipes are anchored on the systemd template above.
For non-systemd platforms, the deployment author writes a recipe
that satisfies the same contract:

1. Two distinct supervised processes on the same host (or across
   hosts) with `SNAPPER_COORDINATOR_INSTANCE_ID=0` and `=1`
   respectively, and `SNAPPER_COORDINATOR_INSTANCE_COUNT=2` in both.
2. Per-instance lifecycle (stop / start / restart / logs) via the
   orchestrator's native mechanism — never by process pattern match
   (`pkill -f` is too broad for multi-instance).
3. Scale-up and scale-down follow the same stop-all → verify-empty
   → start-new cutover flow as the systemd recipes above.
4. At least one concrete recipe per chosen orchestrator, verified
   empirically, with a provenance line:

   ```
   Verified on YYYY-MM-DD against <platform-version>
   ```

   The regex enforced by `tests/meta/test_operations_runbook.py` is
   `^Verified on \d{4}-\d{2}-\d{2} against \S+$` — exact casing,
   anchored to the start and end of the line. The meta-test searches
   the entire file body for at least one matching line; there is no
   required section placement.

Acceptable orchestrators for the non-systemd recipe are
`docker compose`, `kubectl` (Kubernetes), or `nomad` — the
meta-test rejects bare `docker` because `docker run` alone does
not provide the per-instance lifecycle the contract requires.

## Compose restart matrix (broker split)

With the dedicated `snapper-broker` service, restart domains are
independent and each restart has explicit loss semantics on the
at-most-once ZMQ bus:

- `docker compose restart snapper` (backend only) — the bus stays up;
  feed publishers and any strategies container keep publishing, BUT
  signals consumed by the trade runtime during the backend window are
  lost (the coordinator was down; signals have no replay). Feed frames
  keep flowing to other subscribers.
- `docker compose restart snapper-feed` — market-data gap for the
  restart window (publishers reconnect and resume; candle corpus heals
  per feed-resilience recovery below).
- `docker compose restart snapper-broker` — a brief bus blip for EVERY
  participant: PUB frames sent during the window drop, all sockets
  auto-reconnect. Treat as a rare, deliberate operation.
- `docker compose restart snapper-strategies` — strategies-only restart:
  in-memory strategy state is lost (candle buffers rebuild via DB
  warmup; open-position beliefs and one-decision floors do NOT — the
  signal-safety re-assertion gate governs arming anything beyond paper), the
  backend and feed keep running, and consults in flight time out and
  retry on the next window.
- `docker compose restart snapper-egress` — tunnel-routed public feeds
  wait for a usable VPN route. Confirm public readiness via the egress
  runbook before recreating the feed and strategies.
- `docker compose restart snapper-notify` — alert evaluation and configured
  APNs/Android delivery pause for the restart window; the outbox drain on the next
  start recovers queued deliveries, and rule dedup windows persist in
  the database. ZMQ events published while the sidecar is down are not replayed
  in general, so an event that never reached rule evaluation can be missed.
  Portfolio-drift pages additionally have a durable database recovery scan.

A normal restart records the end of every run in `process_runs` as `cancelled`.
After a kill, the next start of a process manager sets the open runs of the dead
one to `failed`. It recognizes a dead manager by its lock file in
`data/process-managers/`, so all containers need the same `./data` directory.
Don't delete files there while containers run. Otherwise their runs stay
`running` after a kill.

Android delivery defaults to off. Both the API and notification service
read the encrypted `android_push_credentials` setting at startup. Check
`snapper android-push-state` before changing the sender. A global disable
retires bindings and leaves a durable disabled revision, fencing old senders.
Restarting with identical active options is idempotent. Changed public
options need a new configuration UUID. Verify delivery on a real device
after deployment. See [Android push operations](android-push.md) for seed
precedence, FCM-only startup and validation limits.


### Frozen event loop

A blocking call can stop a service without an error. The container then stays up and turns
`unhealthy`, but Docker does not restart an unhealthy container. Each service therefore watches its
own event loop: the API after its startup, the feed, strategies and delegate engines, the egress
sidecar, and every native subprocess. If the loop stands still for `EVENT_LOOP_WATCHDOG_SECONDS`
(120 by default), the process writes `Timeout` and the stack of every thread to stderr and exits with
code `1`. Docker restarts the container, and the process launcher restarts a subprocess.

The exit is immediate, like a crash: nothing is drained and no order is cancelled. Find the blocking
call at the top of the `most recent call first` stack in `docker logs`. Set the variable to `0` only
to inspect a frozen process. The broker container is not covered.

### Flat-restart discipline (MANDATORY until venue-truth reconciliation lands)

A strategies-container restart orphans every standing target: the target
re-assertion layer is in-session repair only (`_target` starts empty), so
after ANY restart that touches `snapper-strategies` — including a full
stack down/up — the operator MUST verify positions are flat and flatten
anything standing (`GET /api/positions`, then close) BEFORE trusting
strategy output again. Start every soak or arming window from flat.
This discipline is the compensating control for the documented pre-LIVE
gap (venue-truth position reconciliation + strategy target-state
recovery are NOT built yet).

### Paper-soak checklist and live go/no-go

The 2026-07-03 drill run verified on the split topology: all six
restart domains heal (API ~25s, strategies ~30s incl. DB warmup,
feed ~20s, broker ~30s with bus auto-reconnect, egress ~13s, full cold
start), the signal-safety conventions live-fire (entry re-assert repriced each
bar, `long_only` flat exits at `strength=0.0`, no same-bar duplicates),
one poisoned bus frame is skipped without killing the listen loop, and
the full MCP wake loop works container-to-host (consult admission →
`ai_reviews` frame → host watch → delegate decision inside the deadline
→ resume → attributed target-flat consumed by the trade runtime).

Soak gating (all must hold over the soak window, ≥24h before LIVE
go/no-go):

- No unexplained container restarts; every strategy heartbeat stays
  fresh (no zombie: a dead listen loop must surface as a process
  restart, not a healthy heartbeat).
- Zero signal-safety violations: no `side=sell strength>0` rows from
  `long_only` strategies in `signals` scoped to the soak window.
- Consult admission succeeds each heartbeat window while the delegate
  watch is connected; missed windows are gating.
- The live-trading kill switch (`live_trading_mode` DB setting) stays
  `halted` for the entire soak; LIVE arming is the explicit, separate
  act of setting it `enabled` — only that value admits non-paper
  submits (`reduce_only` and any unreadable/unknown value also block).
- Transient SQLite `database is locked` noise is acceptable ONLY if all
  drills, heartbeats and signal writes heal in-window (a SQLite soak
  does not validate Postgres contention).
- Still OPEN by design before LIVE: venue-truth reconciliation,
  strategy target-state recovery after restart, proprietary parlay/spy
  exit conversion, Postgres for prod, migration head applied in prod
  (`0034` as of 2026-07-20; `0015` was current at the 2026-07-03 drill).

## Verified environments

Verified on 2026-04-18 against docker-compose-v2.29.7

# Kraken Equities (TradFi) market data

For current creation boundaries, catalog quantity evidence and accounting
refusals, see [order execution support](order-execution.md). A client adapter or
public price does not establish account eligibility or enable live trading.

TradFi index futures (Kraken FCM: MNQ/ES/YM/RTY/NKD/M2K) are shipped
in market-data-only mode. The symbol updater remains disabled by
default at code level, while the publisher is registered as an enabled
market-data process. Persisted DB `Setting` rows still control runtime
enable/autostart state, so rollout + rollback happen without code
deploys.

Contracts used by this flow:

- REST: `iapi.kraken.com/api/internal/markets/all/futures-contracts`
  for instrument metadata; `.../{ws_symbol}/ticker/history` for
  historical candles. Requires `Origin: https://pro.kraken.com` +
  `Referer: https://pro.kraken.com/` headers. `update-kraken-equities-symbols`,
  `kraken-equities-backfill-candles`, and
  `scripts/repair_kraken_candles.py --source equities` load the public
  egress pool before these calls. Each request uses the pooled public
  transport. With no usable VPN the call raises `AllRoutesQuarantinedError`
  and does not open a socket from the host address.
  `public_direct_allowed` remains the only direct exception, and
  production does not set it.
- WS: `wss://ws-equities.kraken.com` for live delayed (~10 min)
  ticks + trades. The outer envelope's `delayed` flag propagates
  into every `TickData` message as `is_delayed`.
- Optional realtime WS: `wss://ws-equities-auth.kraken.com/?f`, gated by
  `kraken_equities_realtime_ws_enabled=false` by default. The client mints
  a short-lived token from the configured `exchange='kraken'` Spot wallet
  credential and injects it only into outbound subscribe params. If the
  wallet id is empty, the credential row is missing, or Kraken rejects the
  token mint, the publisher logs the fallback and stays on the public
  delayed feed. When `feed_egress_enabled=true`, the token mint is routed
  through the same `kraken_equities` public egress pool selection as the
  Equities WebSocket so the mint and WS handshake originate from the same
  configured tunnel.
- No order API — every submit route (`POST /api/orders`,
  `POST /api/execution-plans`, `POST /api/trailing-stops`) calls
  `snapper.server._capability_guard.require_tradable` and rejects
  TradFi instruments with HTTP 422
  `error_code=instrument_market_data_only`.

## Realtime authenticated feed

The realtime feed is market-data only. It does not enable orders,
execution subscriptions, or account channels in Snapper. To enable it:

1. Seed or select a wallet credential row with `exchange='kraken'`,
    `credential_type='api_key_secret'`, and Kraken's WebSocket interface
    permission. See the token endpoint in
    [Kraken Spot API key permissions](configuration.md#kraken-spot-api-key-permissions).
2. Optionally set
    `kraken_equities_realtime_wallet_public_id` to pin a specific wallet —
    either `<wallet_public_id>` used verbatim, or `label:<wallet-label>`
    resolved at runtime to the single matching live wallet (fails closed
    to the delayed feed on zero or multiple matches; label form is
    seed-file friendly because public ids are minted per database). When
    this setting is empty, Snapper auto-selects the first active Kraken
    Spot `api_key_secret` wallet credential in deterministic repository
    order.
3. Set `kraken_equities_realtime_ws_enabled=true`.
4. Restart `snapper-feed`; these settings are read when the
    `kraken_equities_feed_publisher` constructs its exchange client.
5. Verify incoming ticker frames have `is_delayed=false`. If token minting
    fails, or no matching Kraken Spot credential exists, the same publisher
    keeps running against `wss://ws-equities.kraken.com` and frames remain
    `is_delayed=true`.

Tokens are never persisted in `SubscriptionRequest.parameters_json` or any
settings row. Reconnect recovery rebuilds the SDK client and replays
Snapper's stable subscription cache with a freshly minted token. Although
Kraken exposes `GetWebSocketsToken` under `/0/private/`, Snapper treats this
read-only market-data session credential as public Equities feed traffic for
egress routing so it can share the auth WebSocket source IP. The token mint
follows the same public egress policy as the WebSocket.

## Market diagnostics

Use these REST endpoints during feed rollout and incident response:

- `GET /api/market/feed-health` — current per-symbol publisher health.
  Filter with `exchange=kraken_equities` and optionally
  `fresh_within_seconds=<n>` to hide stale rows from stopped publishers.
  MCP clients with `read:system_status` can inspect the same projection
  via the bounded read-only `market_data_health` tool (which retains
  stale rows and returns explicit `healthy`/`stale`/`unknown` verdicts;
  see [ai-integration.md](ai-integration.md)).
- `GET /api/market/coverage` — per-exchange counts for active
  instruments, fresh ticks, fresh candles, gated-off instruments, and
  dark instruments. Tune `tick_window_seconds` and
  `candle_window_seconds` to match the venue's expected cadence.
- `GET /api/market/cache/health` — cache and persist-policy snapshot:
  number of cached instruments, cached pair-stat entries, and persisted
  instrument universe size.
- `GET /api/market/cache/stats/configured` and
  `/api/market/cache/stats/{exchange_a}/{symbol_a}/{exchange_b}/{symbol_b}`
  — cached Pearson/cointegration diagnostics for configured pairs.

The feed-health table is current-state rather than SCD2 history. Its
natural key is `(coordinator, exchange, channel, symbol)`, where
`channel` encodes the stream kind and timeframe together (e.g.
`ohlc:1m`) and `symbol` is the wire-format product id, so split-feed
deployments can show which coordinator is publishing a stale or
missing stream.

## Feed resilience and outage recovery

Market-data publishers self-recover from multi-minute network outages on
both the public (egress) and private (direct) paths without operator
action:

- **Persistent recovery.** When a feed goes silent past its liveness
  threshold, recovery runs as a single-flight loop with capped
  exponential backoff (1→60 s + jitter) that retries until messages
  resume or the publisher stops — it never gives up on a timeout.
- **Per-venue liveness thresholds.** Kraken Spot and Futures recover
  after 60 s of message silence (their wildcard/continuous universes
  always tick, so 60 s reliably means a dark feed); Kraken Equities uses
  120 s and is fully suppressed during scheduled CME closure windows.
- **Kraken Equities live-trade age guard.** Each live WebSocket trade is
  parsed against one reception timestamp shared by its frame. Trades more
  than 24 hours old are rejected before they can refresh feed health, enter
  the raw-trade queue, or update the calculated-candle builder; a trade
  exactly 24 hours old is accepted. This leaves ample room for the public
  feed's normal ~10-minute delay while blocking historical replay after a
  reconnect. Rejections are emitted as rate-limited warning summaries.
  Historical recovery remains the responsibility of the REST backfill path.
- **Native-candle liveness.** The message watchdog above shares one
  watermark across ticks, trades, and candles, so a venue whose 1m bars
  arrive on a dedicated native channel (Kraken Spot's `ohlc:1m`) can have
  that channel stall silently while ticks/trades keep the watermark fresh
  (the 2026-06-18 incident: trades alive ~21 h, candles dark). Spot
  therefore also runs a venue-wide candle watchdog: if no native 1m candle
  arrives for 300 s (well above the ~60 s venue-wide cadence) while a
  candle subscription is active, it spawns the same WS-restart recovery
  (which re-subscribes the dead channel). This recovery is candle-aware —
  it is only declared successful once a fresh native candle resumes, not on
  trades alone — and it never escalates to the dark-feed process exit, so a
  candle-only stall cannot kill the still-live trade feed.
- **Transport keepalive.** Every Kraken WebSocket handshake is opened
  with an explicit `ping_timeout`/`close_timeout` so a silently dead
  socket (a yanked link with no close frame) surfaces in tens of seconds
  rather than waiting out the app-level silence threshold.
- **Inbound message cap.** The same handshake defaults `max_size` to 16 MiB
  (`_WS_MAX_MESSAGE_BYTES`). The SDK passes none, and the `websockets`
  default of 1 MiB is smaller than Kraken's spot `instrument` snapshot since
  2026-11-21. Too small a cap closes the socket with 1009 MESSAGE_TOO_BIG and
  makes `update-kraken-symbols` abort below its 95% verification threshold.
- **Bounded connect.** The WebSocket connect itself (`SpotWSClient`/
  `FuturesWSClient` `start()`) is wrapped in a 20 s timeout
  (`_WS_CONNECT_TIMEOUT_S`). The vendored SDK's `start()` polls for the
  socket with a connect timeout that never fires, so on a prolonged
  blackout — where the connector exhausts its reconnect ceiling and never
  establishes a socket — an unbounded `start()` would hang forever and
  wedge in-process recovery (only a process restart would clear it).
  Bounding it makes a stalled handshake fail fast so the recovery loop
  tears the partial client down and retries with a fresh one, reconnecting
  as soon as the network returns.
- **Bounded teardown.** Tearing a client down is bounded too: every venue
  WS close runs under a 10 s timeout, and a close that times out or raises
  escalates to a last-resort force close that cancels the SDK's connector
  run tasks, drains them (5 s bound), and closes the SDK's internal aiohttp
  session directly. Previously a close landing during the SDK's reconnect
  backoff sleep (up to ~3 min; the SDK's stop flag did not interrupt it)
  abandoned the SDK's own session cleanup, so each rebuild cycle during a
  prolonged blackout leaked one HTTP session and the abandoned reconnect
  later spawned orphaned background tasks. The reconnect backoff is now
  hardened to re-check the stop flag every 0.5 s and to reap its child
  tasks on every exit path, so blackout-driven rebuild cycles no longer
  accumulate leaked sessions. This covers every process that tears down a
  Kraken WS client — the executors' private clients included, not just the
  publishers. A `close timed out - forcing cleanup` warning followed by
  `kraken WS force-close: leaked aiohttp session closed` is the cleanup
  working, not a fault to act on.
- **Bounded subscribe sends + serialized reconnects.** Every Kraken
  Futures SDK subscribe/unsubscribe send is wrapped in a 5 s timeout
  (`_SDK_SEND_TIMEOUT_S`): the Futures SDK's `send_message` spins forever
  on a client whose socket never came up, and one such send once wedged
  the shared subscribe throttle lock — starving the post-reconnect
  subscription replay and leaving the feed connected-but-dark until a
  process restart. Spot and Equities market-data subscribe sends are not
  wrapped — the spinning `send_message` is a Futures-SDK behavior, so
  those venues rely on the bounded connect, the ping/close timeouts, and
  the 180 s per-attempt recovery bound instead; the Spot *private*
  executions subscribe send IS bounded by the same 5 s timeout (see
  "Private fill-stream supervision"). Client (re)connects are serialized
  per venue (`_ws_connect_lock`), slot writes are compare-and-clear, and
  a connect raced by a disconnect closes its own client instead of
  leaking it.
  Each recovery attempt is additionally bounded to 180 s
  (`_RECOVERY_ATTEMPT_TIMEOUT_S`) so even an unforeseen hang becomes a
  logged, retried failure rather than a silent permanent wedge. Futures
  dark auto-recovery covers the `trade` channel too (its candles are
  synthesized from trades).
- **Dark-feed watchdog.** If a feed stays dark for ~25 min despite
  recovery (a wedged SDK or recovery bug), the publisher exits non-zero
  and `ProcessLauncherService` respawns it. The exit ceiling is kept
  above the launcher's lifetime-restart reset window, so a prolonged
  outage produces an unbounded slow restart-and-retry cadence that
  self-heals the instant connectivity returns — it never permanently
  abandons the feed.

Watch recovery via `GET /api/market/feed-health` /
`GET /api/market/coverage` and the `pub:<exchange>` log lines
(`liveness recovery triggered`, `feed recovered after N attempt(s)`,
`feed dark for …s … exiting for launcher restart`).

### Order-path retry semantics (Kraken Spot REST)

Order **creation** is deliberately excluded from the REST network-retry
wrapper: a network-class failure such as a request timeout is ambiguous
(the order may have reached Kraken and executed even though the response
was lost), Kraken deduplicates `cl_ord_id` only among *open* orders, and
strategy orders are market orders that fill instantly — so a blind
re-send could double a real position. During a network blip an order
submit therefore fails fast (one venue call, logged as
`Network error (no retry, non-idempotent call)`) instead of silently
retrying up to three times; the failure still feeds the REST circuit
breaker so a sustained outage trips fail-fast mode. Idempotent calls
(cancel, fetch, balance) keep the 3-attempt network retry. Expect more
transient submit failures in logs during connectivity incidents — that
is the guard working as intended, not a regression.

### Kraken's limit on private requests

Kraken keeps a counter for each API key. Most private requests add 1 point, and a
request for the account history adds more. The counter falls all the time. Above
its maximum, Kraken refuses reads with `EAPI:Rate limit exceeded`. Orders and
cancels add nothing.

The Kraken Spot executor estimates this counter and waits before Kraken would
refuse:

- **Orders and cancels** never wait for the counter.
- **The lookup after a cancel** follows it without a pause. It waits only while the
    counter has no room. After eight seconds without a turn it is dropped, because an
    exit can wait behind it, see
    [Kraken Spot cancel outcomes](order-execution.md#kraken-spot-cancel-outcomes).
- **The account reading before an order** is three reads. They follow each other
    without a pause. All other reads leave room for one such reading.
- **All other reads** keep a pause of three seconds, and six before a page of the
    ledger. They wait longer when the counter has no room for them.
- **The regular account reading** first waits until there is room for itself and
    for an order. Only then does it take the wallet lock. If orders have used the
    room in the meantime, it gives the lock back and waits again. So it holds the
    lock for about a second. Only if Kraken refuses one of its reads does it wait
    under the lock, for at most 25 seconds.
- **A cash reconciliation capture** yields to orders between reads. Each query
    has 1.75 seconds from taking the key's lock to receiving the whole answer.
    If a query times out, the client closes it before releasing the lock and
    discards the incomplete capture. It leaves an extra point for an order
    while the account ID is unknown. The two-second target covers the wait
    behind this query. The exchange's rate limit and the order's own reads
    can still take longer. The capture alone cannot certify a match.
- **The account observer's ledger pass** uses the same deadline for each
    identity, trade balance and ledger request. It can wait for an idle key
    within the 30-second pass budget. An intervening order ends the attempt,
    even if it already finished while the observer waited. One timed-out
    page can be retried under the same capture deadline and request budget.
    The loss sampler retains its own policy.
    Compare `Kraken Ledgers HTTP duration_ms` in the executor log with the
    full page duration in the receipt. The latter includes pacing before
    lock acquisition. A missing page cannot prove an empty interval.

`KRAKEN_SPOT_LEDGER_CONTINUATION_ENABLED` defaults to `false`. When enabled,
the Spot cash observer can follow a terminal frozen window with one current
window in the same capture. It spends the unused points of the six-point pass
budget and keeps the original pass and capture deadlines. Identity and
TradeBalance each reserve one point. Every dispatched Ledgers attempt costs
two points, including a timeout. A queued or intervening order takes priority.
The current window must cover the entire quiet band on its own and agree
with the old window over their shared wire second. An unproven continuation
leaves the completed frozen receipt and cursor available for the next poll.

If a Kraken Spot closing verdict write times out or encounters an operational
or integrity error, the executor first looks for the exact committed result.
A committed result produces no second event. If the lookup confirms no
commit, the executor can retry the same evidence once. Only two consecutive
write timeouts allow a third attempt. Each retry requires a quiet account
and enough remaining validity for a full write. A failed lookup stops the
sequence. Each write and each lookup has a one-second limit. Together they
share a six-second deadline. The executor keeps the original evaluation
identity, releases the wallet lock between attempts and rechecks the sources
under the lock. Opening writes keep their original limit.

The live Kraken Spot cash observer normally starts every 200 seconds,
including the ledger settlement wait. After a temporary read or write failure,
the same observer can start one fresh observation 10 seconds after the failed
poll ends, if sooner than the next normal start. Consecutive transient failures
then follow the normal cadence. An intervening order, changed credential or
method, or a known ledger permission denial prevents the early start.

`Kraken cash fallback not published` records a reason code when a weak
observation did not replace the current result. The previous verdict expires
300 seconds after its own balance reading. A newer balance alone cannot extend
it, so `stale` can still appear while the next ledger check settles. The
reconciliation view then shows the same reason code in `error`, for example
`trade_balance_unavailable`.

For Spot cash evidence, a positive `TradeBalance.cl` rules out a debt-free
opening. [Kraken reports the field only for unified accounts](https://docs.kraken.com/api-reference/account-data/get-trade-balance).
An omitted field stays unknown. A reported zero alone cannot establish
an opening. The observer can check an individual closing window or the
continuous ledger history since a dated loan observation, up to 24 hours.
Only a separate verified writer may publish the comparison.

A cash capture reports `account_capture_position_not_flat`,
`account_capture_open_orders_not_excluded`, or
`account_capture_credit_not_excluded` when the corresponding quiet-account
check fails. For a stable read that lists open positions or orders and
passes the capture's credit check, the observer stores a bounded set of
native inventory fields with an immutable `refused` disposition. The
private evidence includes opening trade and order identities, original
quantity and closed quantity, and the terms and executed quantity of
waiting orders. The inventory projection is limited to 64 KiB and the
entire serialized evidence for a refused capture to 128 KiB. An oversized
attempt still reports the refusal. Cash settlement
selects only undisposed captures.

Kraken's staking rewards are part of the comparison. A reward is a ledger entry of
type `staking` with an empty subtype and the asset class `currency`, whose fee is
smaller than its amount. It has to fit the running balance of its asset. Then its
amount minus the fee is added to the expected balance. It never counts as a fill,
so a missing or wrong fill still shows. Every other `staking` entry, a deposit, a
withdrawal and a transfer give `unsupported_posting`. The live loss guard has its
own rules for rewards, see
[automatic live loss halt](#automatic-live-loss-halt).

A trade with leverage is part of the comparison if its position starts flat and
ends flat between the two readings (whether opened or closed in one fill or in
several fills). Other leverage conditions give `incomplete`. An open position
interrupts comparison. Lasting refusals can require a new opening:

- `margin_split_opening_unproven`: a position opened in several fills and closed
    in one fill failed the result sum or opening-price bounds.
- `margin_partial_close_unproven`: a closing fill was larger than what was open,
    a single opening and single closing fill left a residual open position, or a
    position closed in several fills failed the result sum or opening-price
    bounds.
- `margin_position_open`: a position remained open at the end of the interval in
    any other residual shape (such as an unclosed opening or multiple fills
    leaving a residual).
- `margin_fill_order_unproven`: fills of one market at the same time mixed
    purchases and sales, ended a position while another fill of that market
    shared the same time, or exceeded the open position without proving within
    the search limit that no subset ended it. For rollover proof, this also
    covers a charged opening that earlier closes could have fully consumed
    in some order of its simultaneous openings.
- `margin_rollover_unproven`: the charge did not identify an opening with
    quantity left after earlier FIFO closes, arrived before its four-hour
    billing boundary, exceeded 0.04% of the original fill's cost plus one
    posting unit, or used an unsupported asset, shape, or amount. Cash replay
    checks a charge before a close at the same timestamp. A charge posted after
    its opening was fully consumed leaves the interval incomplete.
- `margin_third_asset_conversion_unproven`: Kraken took an asset from outside of
    the pair to pay for the fee or a loss.
- `rounding_unproven`: a leveraged fill group gave different posted fees when
    rounded per part versus after summing, or a single fill's ledger posting
    matched only under a rounding rule other than half-up within the reported
    precision.

`kraken_spot_api_levels` says how much Kraken allows a wallet's account:

| Level | Maximum | Points lost per second | Account history |
| --- | --- | --- | --- |
| `starter` (default) | 15 | 0.33 | 3 points |
| `intermediate` | 20 | 0.5 | 4 points |
| `pro` | 20 | 1 | 4 points |

Kraken's [developer page](https://docs.kraken.com/exchange/guides/rest/ratelimits)
and its
[support page](https://support.kraken.com/articles/206548367-what-are-the-api-rate-limits-)
don't agree: the first one says 2 points for the account history, the second one 4.
The default is enough for the lowest level on both pages. Set a higher one only when
Kraken has confirmed it for the account, for example
`{"<wallet public ID>": "intermediate"}`. At `starter`, an order right behind another
one can wait about nine seconds for its account reading, at `intermediate` about six.

If Kraken refuses a read anyway, the executor takes the counter as full, and all
reads wait until there is room again. It repeats a read that an order waits for
once. The log line starts with `Kraken refused private`. If it comes back, remove
the wallet from `kraken_spot_api_levels`, or look for another program that uses the
same API key. If neither is the reason, Kraken counts more than its pages say, and
the numbers in `kraken_call_counter.py` have to change.

The estimate knows only the requests of its own executor. Three points stay free for
others with the same key: the tokens for private WebSockets, `live-wallet-release`,
`scripts/check_balances.py` and `scripts/test_live_orders.py`. Don't run them in a
loop beside a live executor, and don't give one key to two wallets.

This shows on PostgreSQL how long each reading took. All of that time, an order or
the booking of a fill has to wait for the wallet:

```sql
SELECT observed_at, (evidence ->> 'answered_at')::timestamptz - observed_at AS held
FROM live_wallet_observations
ORDER BY id DESC
LIMIT 20;
```

### Kraken Spot cash checkpoint rollback

Keep the image from [#1290](https://github.com/mateusz-klatt/snapper/pull/1290)
as the emergency rollback target for the checkpoint release
[#1289](https://github.com/mateusz-klatt/snapper/issues/1289). Deploy the base
image and verify it before deploying checkpoints. Record the first opening only
after the checkpoint release passes its production checks. Migration `0094`
(shipped in #1290; #1289 adds no further schema migration) creates the cash
writer tables and, on existing tables, adds the nullable
`margin_certificate_public_id` column, foreign key
`fk_portfolio_recon_obs_margin_certificate`, and check
`ck_portfolio_recon_obs_margin_certificate` on
`portfolio_reconciliation_observations` while updating the method-status and
non-full-evidence `CHECK` constraints on both
`portfolio_reconciliation_observations` and `portfolio_reconciliation_states`
to admit certified `margin_ledger_replay` verdicts.

An exact `matched` comparison can move the opening after six hours. The
durable transition keeps the original closing cut and its source certificate.
The #1290 image cannot use a promoted closing cut as an opening. Rolling back
from #1289 to #1290 while a promoted cut is current therefore makes the accounts
page report `"not reconciled"` (`incomplete`) or `"corrupt"`, and never a false
`matched` (including `"corrupt"` for a few seconds during a rolling container
swap back to #1290 while an older reader sees promoted state before containers
settle). Immediately after an `A -> B` match is promoted, a still-fresh read
on #1290 reports `"not reconciled"` (`incomplete` with
`margin_cash_authority_unavailable`), and subsequent #1290 cash polls publish
balance snapshots and `"not reconciled"` (`incomplete` with
`observation_failed`). Once a successor comparison (`B -> C`) has already
matched against the promoted opening, each #1290 observer poll still commits
its durable balance snapshot and snapshot event, catches a reconciliation-only
`RuntimeError` without emitting a new reconciliation event, and leaves the
accounts page showing `"corrupt"`.

In both rollback states reconciliation authority is withheld, while current
account snapshot publication, Spot order submission and execution, the live
wallet loss guard, and the Futures loop continue operating normally. After a
successor `B -> C` certificate exists, use a checkpoint-aware release for
normal recovery and reserve the #1290 image for emergency fallback once those
live paths have been verified on the deployment images. Keep the database and
checkpoint evidence untouched during a rollback: no database rollback or manual
evidence edits are needed, and returning to the #1289 image restores
authoritative `matched` comparisons from the retained opening with its original
dated loan observation. A replacement created after a lasting refusal stores
an independent opening with its own dated loan observations and current Kraken
balances. It uses the independent opening format from #1290.

Run the read-side check against the retained #1290 source and a scratch SQLite
database with a promoted opening. The test starts the #1290 reader in a separate
process before and after the successor match and verifies the checkpoint reader
and writer against the same persisted state.

```bash
SNAPPER_CHECKPOINT_ROLLBACK_SOURCE=/absolute/1290-checkout/src \
  .venv/bin/python -m pytest -o addopts='' \
  tests/data/test_margin_cash_checkpoint_read_authority.py -k base_release
```

### Ambiguous submits — the UNKNOWN order state

On every venue client, an otherwise-successful submit response whose
snapshot is missing or whose venue order id is unusable is placement-unproven
and enters this ambiguity path; it never directly fabricates REJECTED.
An id is usable when it is text that is not blank. It is never trimmed or
converted from another type, so a null Kraken `txid` counts as missing.
The same applies to a submit that fails *after the request may have left
the process* (request timeout, connection reset, gateway 5xx, or an
unparseable success body) where the adapter can establish that timing.

Adoption has the same check. When a lookup finds the order but returns an
unusable id, the executor logs CRITICAL and does not adopt it. The venue did
answer, so this never counts as proof that the order is absent. The command
stays unresolved and later sweeps ask again. Check the order on the venue.
On the Kraken Spot
ccxt path the same treatment covers a submit whose placement is simply
*unproven*: a venue error ccxt could not classify — the bare
`ccxt.ExchangeError` type — parks and verifies rather than rejecting,
because "not proven safe to reject" is not the same as "rejected". The executor
first verifies against venue truth — up to three lookups by client id
(`cl_ord_id` on Kraken Spot via open+closed orders, `cliOrdId` on
Futures via order status; 15s bound each). The spacing before each
lookup depends on which kind of ambiguity produced it. A *lost
response* backs off 2s/5s/10s, because the venue may still be
materializing an order the request just created and its listings lag
the write. An *unclassified venue error* takes its first lookup
immediately and then 2s/5s, because the venue answered synchronously
and is healthy: nothing is in flight, so a collision can only be
against an order already resting from an earlier delivery. That
matters operationally — verification runs inline on the executor's
single order-command loop, so a delay there also delays a queued
cancel for an unrelated live order. The two-consecutive-absence rule
is identical on both schedules. A found
order finalizes as accepted (an already-terminal one additionally
projects its fills through the disappeared-order reconciler); two
consecutive authoritative not-found answers permit rejection only when the
durable original command material and executor scope are also proven. A material
conflict or unavailable proof holds that inference; it does not manufacture a
venue rejection. When verification or durable request/scope proof cannot establish
a safe terminal outcome — including an unreachable venue, unsupported lookup,
unavailable proof, or conflicting material — the executor parks the order, records a non-terminal
`order_submit_unknown` venue event, and publish a single
`orders.events.*.unknown` message:

- the engine **holds its in-flight guard indefinitely** (the 60 s
  timeout valve is disabled while UNKNOWN) so no replacement order can
  double exposure while the original may be live;
- a safety-critical `order_unknown` operator alert fires ("do not
  assume flat" for ambiguous submits; "do not assume the order is
  cancelled" for ambiguous cancels emitting `OrderEventData` on
  `orders.events.*.unknown`, each with a 5-minute dedup window);
- failures that provably happened *before* any send (circuit breaker
  open, credentials, symbol/order-type validation) and venue replies that
  prove refusal still reject immediately. The Kraken Spot ccxt path treats
  a typed `ExchangeError` subclass as a definitive refusal, such as
  `InvalidOrder`, `InsufficientFunds`, `BadSymbol`, `PermissionDenied`, or
  `BadRequest`. An error ccxt left unclassified is
  matched on runtime TYPE, never on the venue's error text — Kraken
  documents no duplicate-`cl_ord_id` error and ccxt maps none, so the
  wire text for the motivating case is unknown and a string match would
  be a guess. A breaker-open refusal additionally lands a durable terminal
  disposition before its REJECTED — a venue event recording the
  refusal plus the command row moved to FAILED — and publishes the
  rejection with reason `circuit_breaker_open`, so consumers can tell
  an infra refusal from a venue rejection and a redispatched frame can
  never resubmit the command after the breaker closes; if any step
  fails, the entry parks and the 60s reconciliation loop reruns the
  disposition until engine intent is released. Connection
  refused rejects immediately only on Walutomat, where httpx surfaces
  connection-setup errors distinctly; on Kraken Spot and Futures
  connection-setup failures park as UNKNOWN by design, because the ccxt
  and `requests` transports cannot reliably distinguish sent from
  not-sent (a connection error can fire mid-body), and a false park
  merely alerts while a false rejection could double a position.

A Walutomat submit enters verification when the HTTP response is anything
other than 200 or the response cannot establish the outcome. The original
`submitId` stays with the command for lookup. A definitive venue refusal
requires HTTP 200, `success=false` and a documented refusal code with
complete error details. [Walutomat API v2](https://api.walutomat.pl/v2.0.0/v2_0_0.yaml)

Walutomat verification checks active orders first. When an order filled
during the ambiguity window and is no longer active, the adapter also
checks the newest account-history page for the submitted `submitId`.
It adopts a non-terminal OPEN existence witness only when history
positively supplies both opposite-signed `MARKET_FX` currency legs,
each carrying the requested submit id, and one unambiguous venue order
id. The witness carries the observed fill-so-far but never claims the
requested amount or completion, which account history cannot prove.
History absence, an incomplete leg pair, multiple matching order ids,
or a zero-fill cancellation does not prove refusal and therefore
continues to park UNKNOWN.

Kraken Futures lists an order while it is open and until five seconds after
its end. If it doesn't list the order, the adapter also looks for the client
order ID in the newest 100 fills of the account:

- A fill proves that the order exists. The executor adopts it as open, and the
  disappeared-order reconciler then determines its end.
- No fill proves absence only if the list has fewer than 100 entries, or
  starts at least 30 seconds before the order was made. Otherwise the lookup
  fails, and the order stays UNKNOWN.

A futures order that isn't reduce-only carries `processBefore`, 30 seconds
after it was sent. Kraken refuses it after that time with
`wouldProcessAfterSpecifiedTime`. Like on spot, absences count only from
60 seconds after a lost answer. A reduce-only order has neither a time limit
nor that wait: a wrong clock must not keep a position open, and repeating the
order can't open one.

Kraken Futures uses `python-kraken-sdk` for the private send-order call.
The SDK's `check_send_status` raises only for status strings present in
its exception assignment and otherwise returns the payload unchanged;
it also returns payloads with no `sendStatus`. The Snapper Futures
mutation call site therefore validates the returned `order_id` and
raises a venue-answered ambiguity when `sendStatus` or its identity is
malformed. It accepts only explicitly classified placement statuses,
keeps the SDK's known definitive-refusal behavior, and parks any
unmapped status even when an order id is present. This closes the
unmapped-error path without patching the shared SDK boundary used by
live market-data and read endpoints.

Resolution: a late `accepted` event clears the UNKNOWN flag (the order
resumes its normal lifecycle with the guard still held until fills); a
COMPLETE fill or a rejection releases the guard entirely. A partial
fill alone neither clears the flag nor the guard — the order stays
guarded until its terminal event.
A PARKED UNKNOWN order is retried by the 60s reconciliation loop
(fresh venue-verification round each cycle); if it stays unresolved
across cycles, check the venue's open and closed orders for the client
id from the alert before taking any manual action.

**"Order needs a manual check":** the venue has the order, but Snapper's own
`orders` row contradicts it. The row names another venue order, or it has already
ended while the order is open. Snapper then doesn't adopt the order: it books no
fills for it, and the guards of its instrument can stay closed. It asks again every
60 seconds and alerts once per process. The log has a CRITICAL line with the row ID,
starting with `Recon: refusing`.

1. The wallet owner looks the order up at the exchange and cancels it there if it
   isn't wanted. Snapper can't cancel an order that it hasn't adopted.
2. An operator compares the row with the venue order and its fills, and has the row
   repaired. Never change the row in place: `orders` keeps every version.
3. The next reconciliation cycle then adopts the order by itself.

If the row can't be read at all, nothing is refused. The adoption waits for the
next cycle, because the row can have fills that would be booked twice.

The same 60s loop also heals fill gaps: when the venue reports more
filled quantity than the executor has recorded, it emits a corrective
fill, pricing market orders that lack a snapshot price from the VWAP
in the venue's own per-order fills summary (`get_order_fill_summary`).
Only when no venue price resolves at all does it log
`Recon: fill gap ... no price on market order, skipping corrective fill`
— a fill mismatch needs manual reconciliation against the venue's fill
history only if that ERROR persists across cycles.
Correctives also carry the venue's real cumulative fee — the order
snapshot's running commission, or the fills-summary total — instead of
fabricating a zero fee. When the snapshot carries no fee and the fills
summary cannot answer (failed lookup, partial page, an implemented
source with no rows), the corrective is deferred with a WARNING for at
most 5 cycles, then emitted fee-less under a single CRITICAL log so
the order can still reach its terminal state. After that CRITICAL the
quantity is healed but the fee is not — reconcile the fee manually
against the venue's fill history.

On Walutomat, where fills come from polling, an order that disappears
from the active list is never guessed terminal: a failed final-state
query keeps the order tracked and retries every poll cycle (a wrong
FILLED would create phantom position; a wrong CANCELED would free
engine intent while the order may have filled). Each failed attempt
logs a WARNING; the 10th consecutive failure escalates to a single
CRITICAL and the retries continue. On that CRITICAL, check the order
on the venue — no manual terminal injection is needed, and the 60s
reconciliation loop converges the pending entry independently once
the venue answers.

Kraken Futures uses a separate [native inventory observation path](order-execution.md#native-inventory-observations).
Its startup recovery and periodic reconciliation keep durable orders parked
until their original selected submission context can be established. An observed
absence is not a terminal order result; unavailable inventory is not an empty
book. The financial healing and adoption behavior above does not apply to this
parked Futures path. A warning identifies parked durable orders and inventory
availability. Do not inject synthetic acceptance, terminal or corrective-fill
events to resolve it.

### Inventory schema rollback compatibility probe

Before upgrading an existing deployment to 0066, verify the retained rollback
image against synthetic populated inventory history. The preparation command
uses the checked-out source and development dependencies to create a new
directory; it refuses to replace an existing one:

```bash
PYTHONPATH=.:src:proprietary/src:integrations/snapper-delegate/src \
    .venv/bin/python -m scripts.verify_inventory_rollback prepare /absolute/new-fixture
```

Use the exact retained image ID for the probe. Mount only that new fixture and
the probe script, leave `PYTHONPATH` empty and supply no deployment environment
file or production mount:

```bash
docker run --rm --network none --cap-drop ALL \
    --security-opt no-new-privileges --user "$(id -u):$(id -g)" \
    --workdir /fixture --env PYTHONPATH= \
    --mount type=bind,src=/absolute/new-fixture,dst=/fixture \
    --mount type=bind,src=/absolute/checkout/scripts/verify_inventory_rollback.py,dst=/probe.py,readonly \
    --entrypoint python sha256:EXACT_RETAINED_IMAGE_ID /probe.py probe /fixture
```

The probe initializes the installed image's actual `SettingsService`, performs
existing setting, wallet, symbol and recovery reads through its repository and
checks that the genuine captured/pending inventory rows remain unchanged. The
SQLite connection is read-only. Exit zero and the same evidence fingerprint
prove this bounded database/application-read compatibility. They do not prove
default-image UID permissions, complete seven-service startup or venue behavior;
normal deployment health and read UAT remain required. Never run a populated
schema downgrade or seed production to obtain a passing probe.

### Stop orders — venue support and pre-send rejects

Order commands speak the core order-type vocabulary end-to-end —
`market`, `limit`, `stop`, `stop_limit` — across REST, MCP, the
durable `trade_commands` rows (a stop's trigger is the
`trade_commands.stop_price` column), and the outbox frames. Venue wire
names (`stop-loss`, `stop-loss-limit`) appear only at the executor's
venue boundary, where the request is translated immediately before the
exchange call — never on the bus or in `trade_commands`. Older
execution plans may still carry the legacy `venue_order_type` wire
value in their params; readers normalize it back to the core
vocabulary. The following describes adapter order-type support. The separate
[product creation boundary](order-execution.md) still refuses tokenized and
derivative creation, including Kraken Futures, until accounting is integrated.
Adapter support alone does not authorize a submit. Venue support:

- **Kraken Spot** and **Kraken Futures** accept `stop` and
  `stop_limit`: the trigger comes from `stop_price`; once triggered,
  `stop` executes at market and `stop_limit` places a limit order at
  the command's `price`.
- **Walutomat** (its FX market API has no stop orders) and **paper
  trading** (no trigger simulation — a stop would fill immediately,
  misrepresenting the protective semantics) reject every stop-typed
  submit.

A stop-typed submit that cannot be sent whole is rejected PRE-SEND:
the failure is provably-not-placed, so it takes the definitive-reject
disposition (REJECTED published, durable `order_rejected` venue event,
engine in-flight intent released) — never an UNKNOWN park, never a
venue round-trip. The pre-send gates are:

- an order type with no venue wire mapping (vocabulary error);
- `stop` / `stop_limit` with no `stop_price`;
- `stop_limit` with no `price` (the limit leg) on the Kraken venues;
- any stop on Walutomat or paper.

`POST /api/orders` and the MCP `submit_manual_order` tool refuse the
same malformed shapes up front — unknown `order_type`,
`limit`/`stop_limit` without `price`, `stop`/`stop_limit` without
`stop_price` — before any command row is persisted (HTTP 422 on REST;
the same evaluator rule surfaces as a tool error on MCP). An
executor-side pre-send stop rejection in the logs
(`Error processing order ...` followed by the REJECTED publish) is
therefore safe to act on: nothing reached the venue, engine intent is
released, and the command can be corrected and resubmitted.

### Duplicate-dispatch guard and dispatch TTL

Two executor/outbox gates close the remaining order-flow loss windows:

- **Duplicate-submit guard.** A coordinator crash between the ZMQ
  publish and the CREATED→DISPATCHED commit (or a failed bulk write)
  re-publishes the same `client_order_id`. The executor now drops such
  replays silently: an entry already pending, an accepted order
  awaiting its durable-event heal, or durable venue-event evidence
  (accepted/fill/terminal/unknown/breaker-open/interlock-blocked —
  rejections excluded so legitimate retries still flow) all block the
  re-submit before the venue order-placement call. Two evidence kinds
  are exceptions to the silent drop: a replay carrying breaker-open OR
  `order_interlock_blocked` evidence reruns its own terminal disposition
  (above) so a crash mid-disposition cannot leave engine intent held.
  A failed evidence check drops FAIL-CLOSED.
- **Dispatch max-age TTL** (`TRADE_COMMAND_DISPATCH_TTL_S`, default
  30s, `<= 0` disables). The outbox expires stale CREATED create/submit
  commands only when it finds no submit evidence. For live Kraken orders
  it takes the wallet and order locks and rechecks the current revision,
  venue events and recorded send claim before marking the command EXPIRED.
  Only a successful expiry releases engine intent. If the executor has
  already claimed the send, reconciliation remains responsible even
  when no venue event has arrived yet. If expiry wins, the executor
  cannot claim the command for a new send.
  Stale frames buffered through an outage (the order-flow socket has no
  high-water mark) are resolved at the executor against venue truth: a
  frame whose order EXISTS under the client id is adopted as accepted
  (a crash-window replay that actually placed), an unverifiable frame
  drops silently (the row stays DISPATCHED for the verification sweep
  below and the engine valve), and only a venue-verified-absent frame
  rejects. A live Kraken frame whose send was never claimed needs no
  venue answer: the executor closes its wallet reservation under the
  wallet fence and rejects it at once. A stale row that DOES
  carry submit evidence publishes anyway and is absorbed by the
  duplicate guard — expiring it would fabricate a terminal state for a
  possibly-live order. Cancels and replaces are exempt: expiring a
  stale cancel would strand a live order, and replace outcomes are
  reported on the lightweight cancel/replace event path. Keep the TTL
  below the engine's 60s in-flight valve.

Behind the two gates, the durable command plane reconciles itself. The
coordinator's reconciliation loop folds the append-only `venue_events`
rows into `trade_commands` status advances (ack, partial/full fill,
terminal), which rescopes its stale-command logging: a
`stale command ... no venue evidence` WARN fires only for an over-age
create/submit command with ZERO venue evidence (a real anomaly);
unknown-only evidence logs at INFO (executor verification is already
working it); a command with real evidence is silent — an old open
limit order is healthy, not stale. Cancel commands keep the legacy
WARN until their target order has ended: a `dispatched`,
`direct_dispatched` or `accepted` cancel whose create or submit command is
`cancelled`, `filled` or `expired` with venue evidence is retired, as
`cancelled` when the target's cancel was observed after the cancel was
created and as `rejected` otherwise, with the target's end in
`terminal_at` and the reason in `last_error`. A target cancelled or
expired only locally leaves the cancel and its WARN unchanged. The executor's 60s cycle works the zero-evidence queue from the
venue side: each unresolved DISPATCHED command gets a client-id lookup
— a found order is adopted under its original request (this also
recovers parked-UNKNOWN entries lost to an executor restart; the
DISPATCHED row is the durable record of the send intent), and only two
consecutive authoritative absences on a command younger than an hour, with
proven unchanged command material and executor scope, auto-REJECT to release
engine intent. Absence never auto-rejects when
the dispatch TTL is disabled (nothing expires frames, so one may
legitimately still be in flight at any age) or past the hour bound
(venue closed-order lookback makes absence non-authoritative) — those
cases WARN for operator attention instead. A live Kraken command whose send was
never claimed needs no absence proof. The executor ends it at any age and with
the TTL disabled, see the order guard section below. Consecutive executor venue
reconciliation failures are exposed on executor heartbeats; after
three failures, the coordinator halts known real shard keys for that
exchange/wallet scope and drops new cold-path signals for the same
scope until a healthy heartbeat clears the scope gate. Existing shard
halts remain explicit operator/release decisions.

The same cycle adopts ghost
orders — open at the venue under our client id with no in-memory entry
— by rebuilding the request from the command row; an open order with
NO command row is foreign/manual, warned about once and never touched.
A durably REJECTED command later found open (or with live venue
evidence postdating the rejection) is healed loudly: the order is
adopted and the command resurrected to ACCEPTED, so a false rejection
cannot silently strand a live order.

Adoption also re-arms the engine. Every adoption of a venue-LIVE
order — ghost adoption, ambiguous-submit verification, the
false-reject heal, startup recovery of a venue-verified-open row —
publishes its ACCEPTED with `reason="adopted"`; terminal-snapshot
adoptions stay reason-less (re-arming for a dead order would block
honest emission). On that marker the coordinator re-arms a running
engine's RELEASED in-flight guard (it consumed the false REJECTED, or
the 60s timeout valve had already cleared it), so the next signal
cannot emit a second order while the adopted one still works the
book. A `RE-ARMED in-flight intent for adopted order ...` WARN in the
coordinator log is that guard working, not a fault. An engine already
in flight for a DIFFERENT order is never clobbered (WARN — both
orders stay live and fills of the adopted one still book position),
and a client id retired by an honest terminal (FILLED fill or
cancelled/expired confirm; rejections never retire) refuses late
duplicate adopted frames. A failed adopted ACCEPTED publish parks on
the executor and the 60s reconciliation loop retries it until it
lands.

### Order-resolution guard

The in-flight timer controls when the engine can try its next order. The
database decides whether it can commit that order. Each live CREATE or
SUBMIT records an `order_resolution_guards` row in the same transaction as
its command under the wallet execution fence. This includes strategy
orders, manual REST and MCP orders, plan children, guard-scanner
compensations and one-shot legs.

When an order remains unresolved on a wallet, exchange and instrument,
another order on that scope needs proof that it can only reduce exposure.
The Kraken wallet snapshot must cover the entire exit after deducting
other reservations and working orders, including claims on the same asset
from other pairs. Each sibling claims its full sent quantity until its
release is confirmed. An operator release awaiting confirmation and a
closed order with conflicting fill evidence still count. A sibling with
multiple claims counts once. Margin exits also require reduce-only. The
command needs its own matching reservation. A projection checkpoint, a cached guard or
the reduce-only flag alone cannot establish inventory. A failed proof
raises `order-resolution-pending`. Wallet evidence that is missing, older than 90
seconds or unreadable raises `live_wallet_exposure_unverifiable`. An exit does not
give up on either code. A stop or trailing plan stays armed, retries with a backoff of 2 to 30 seconds and
alerts after 60 seconds. After fresh evidence arrives, the close can therefore
still wait up to 30 seconds. The alert also covers a committed close that expires
without being sent and is replaced: it counts from the commit of the first close until the
venue accepts or fills the close. A one-shot sell returns to the next poll until its exit deadline. A
refused paired compensation goes to an operator at once, and a refused one-shot
buy is an incident. Other orders are refused at once.
Paper commands and cancels do not require a live CREATE guard.

An open order placed by hand at Kraken can have a form that Snapper can't read, for
example with an attached close order. The log names it: `Kraken order ... can't be read
and blocks new exposure`. Until it is gone, the wallet refuses every order that adds
exposure with `live_wallet_exposure_unverifiable`. An exit still passes, unless the order
can use the same holding, which is one of the two currencies of its pair or the margin
position on it. Then the exit waits like above. If Snapper doesn't know the pair, every
exit waits. An unreadable order with a client ID can be Snapper's own, so the whole account
reading fails, as it does for a one-shot round trip beside any unreadable order. Cancel the
order at Kraken to end this.

The outbox and executor both check the original admission. A legacy command
without a matching guard remains blocked. Never create a replacement guard
to authorize a replay. Kraken checks again in the wallet transaction before
the send claim commits. If another guard has reopened since admission, the
fresh wallet check must still prove a covered exit. Rotating a Kraken
trading credential invalidates cached inventory in the same transaction.
The new credential must supply fresh evidence before admission can resume.
Recovery holds, owner resets and reopened generations
cannot authorize a new send. Missing evidence and read failures hold the
order for verification. A durable rejection prevents resubmission even
before the coordinator sweeps the order.

The coordinator checks for release after fills, rejections, cancels and
expiry, and sweeps open guards every 15 seconds. The wallet fence precedes
the per-order locks. Terminal fills and cancels require a venue cumulative
quantity that agrees with durable bookings. Every terminal total must be
finite and nonnegative. Conflicting totals, including zero and a positive
quantity, keep the guard open. This is on purpose: no later report can show
which total was right, so the guard stays open until an owner reset. A first
report without a quantity is no contradiction, and a later one may supply it.
An uncontradicted rejection can
also end the order. After a Kraken send claim the wallet has to agree: its
reservation closes with `rejected` after a definitive refusal, or with
`never_accepted` when Kraken lists the order nowhere after its deadline and the
settlement delay. Until then the guard waits. With the default delay of 60
seconds, an order that Kraken never received ends by itself within about three
minutes of the send. A longer `live_wallet_settlement_delay_seconds` adds to
that, and so does every failed account read. A warning after two minutes that the
order `has been unresolved` is normal for such an order. If Kraken
lists the order as open after all, the guard closes again with that account
reading and stays closed until an owner reset. An order that shows up late may
also have filled or ended before the next reading. After the `never_accepted`
close, every account reading therefore asks Kraken for the order once more by its
client order ID. This ends after ten minutes and ten good readings, or after a day.
If Kraken reports the order, the guard closes again in the same way, even if the
order ended without a fill. Conflicting wallet activity requires review.
The absence of venue events is sufficient only for a
proven pre-dispatch expiry or cancellation, or a recorded pre-send refusal.
A wallet `started` marker rules out this absence proof even if the command
has since expired. Elapsed time alone never releases a guard. A dispatched
Kraken order without that marker never left. The executor closes its
reservation and records the rejection that releases the guard, also while
Kraken doesn't answer. The log line reads `Rejected Kraken order ...: command
was never sent to Kraken`. If the executor held a closing order before, the line
also says what held it last, for example `an earlier order for this quantity is
not settled yet. Check whether it was filled before you try again`. Other
unsent closing orders ask the owner to check whether the position is still open
before submitting another close. The alert carries the same text. A restart
forgets the held cause and keeps the unsent notice and position check.

The share of the wallet that such an order had reserved is free before that. As soon
as its command is `failed`, `rejected`, `cancelled` or `expired`, the next order of the
wallet can use it. That order doesn't wait for the next account reading.

Two kinds of unsent orders end differently:

- A fired protective stop goes back to its plan. The command becomes `failed`
    with `protective_dispatch_expired`, and an active plan sends a new stop. If the
    plan can't take it back, each cycle logs `Protective Kraken order ... never
    left, but its plan can't take it back`, and the guard stays until an owner
    reset.
- An order whose stored terms can't be read or proven only gets its reservation
    closed. It is never sent, but its guard also stays until an owner reset.

If the reservation of an unsent order can't be closed, the log says `Cannot
close unsent Kraken order ...` in each cycle and the order keeps its share of
the wallet. After more than 10 minutes of this, the wallet owners and the users
who may reset the live halt get one safety-critical alert for that order:
`Unsent Kraken order still blocks wallet room`. Check the executor log for the
order and restart the executor. If the closure still fails, free the order with
[`live-wallet-release`](cli.md#live-wallet-release). The 10 minutes are counted
in the executor's memory, so a restart starts them again. An order that was
claimed for sending never gets this alert. The alert needs a notify container
of the same release or a newer one. An older one drops the notice with the
warning `Ignoring malformed live wallet safety page`.

The sweep identifies each order by wallet, exchange, client order ID and
guard generation. When wallets share a client order ID, the coordinator
defers an ambiguous notification to the next scoped sweep. A proof that
finishes after the guard reopens can only release the generation it read.
Conflicting venue order IDs, instruments, sides or shard identities
prevent automatic release.

Fill dedupe is durable as well. Every booked fill is written to
`order_booked_fills` in the checkpoint transaction that books it. The table
has a unique key on wallet, exchange, client order id and venue execution id.
A fill already booked before a restart is dropped before it reaches the
engine. Consistent redeliveries of the same identified execution contribute
one quantity to the proof. A cumulative report alone adds no extra fill.
Each booking needs a matching native execution or trade identifier on the
same shard. The guard stays open when a receipt has no matching execution,
even if the total equals a terminal report. Once the individual deltas
account for the full quantity, an identified cumulative status report
needs no separate receipt. Each running total must agree directly with
both the reported and the booked fills up to that point. The proof checks
totals in increasing order and can place fills that lack a running total
together in one gap or at the end. More ambiguous sequences stay guarded.
Without complete deltas, only a single identified execution with one
receipt matching its cumulative quantity can pass. Contradictory details and
unidentified positive cumulative fills keep the order guarded.

When a live fill lacks a unique venue execution identifier and
no durable alias can establish it, the coordinator logs an ERROR and holds
the order (`fill_without_exec_id`) until an audited owner reset. A reset
records the public IDs of the unidentified events reviewed under the order
lock. A later observation with a new ID needs its own review, even when its
timestamp precedes the reset. A reset cannot authorize replay.
A terminal update with
zero size delta and no fee can still settle the order status without a new
booking. During recovery the event must identify one matching engine shard
before the coordinator can adopt a booking. It withholds
the affected position projection. Proven reductions and unrelated wallets
remain available. If the hold cannot be persisted, recovery fails closed.
If a checkpoint still meets a duplicate, the database refuses the whole
checkpoint. The coordinator then logs a CRITICAL `checkpoint for ... refused`
line, stops checkpointing that shard and marks its projection as no longer
certified until a restart recovers it from the database.

A rejection contradicted by an acceptance, a terminal report or a fill is
stored as a `rejection_contradicted` hold. If the rejection already released
the guard, the coordinator reopens a new generation before rearming the
engine. When the reconciler restores a rejected live order to accepted,
it records the hold in the same transaction as the command update. This
also protects a guarded order whose acceptance notification was lost.
A held guard requires an audited reset.

A fill can still arrive after a cancellation or an owner reset released the
guard. The venue event writer reopens the guard in the same transaction as
the new fill evidence. This includes a redelivered execution that was never
booked. A consistent replay of an already booked execution leaves the guard
released. The coordinator also checks the guard before applying a live fill
and logs a warning if it reopens the guard itself.

The new generation blocks increases in exposure until the recorded fills
and the venue's cumulative quantity agree again. If a guard reopens after
a reset, reconcile the venue executions with the latest checkpoint before
considering another reset. If the coordinator cannot persist the reopen,
it withholds the fill and marks the projection uncertified. Conflicting
spot financing evidence also prevents the fill from entering the booking
queue.

Unusable fill amounts: a fill is refused before it changes any state when its
size or price is not a positive finite number, when its cumulative size is
negative or not finite, or when its fee, its multiplier-adjusted notional, or
its fee-adjusted cash delta is not finite. The coordinator logs an ERROR with
the amounts, marks the shard's projection as uncertified, refuses further
orders and checkpoint writes on it, and durably parks the order's resolution
guard (`unusable_fill_amounts`, or `fill_without_exec_id` when it also lacks
a venue execution id) so new live orders stay refused across all processes
until an owner resets it with `snapper order-resolution-reset`. If the
wallet or instrument cannot be identified, the whole process stops dispatching
orders. Recovery applies the same rule to recorded fills and aborts
checkpoint delta replay when a fill is unsound, so a restart alone does not
clear a fill that was recorded with such amounts. Compare it with the
venue's fill history first.

Recovery review: when the executor cannot restore a live order on start-up,
it opens or reopens the order's guard and holds it (`recovery_review`). New
exposure on that wallet and instrument stays refused until an owner reset,
not only flagged in the executor heartbeat.

On start-up the coordinator rebuilds the guards from the database. It opens
guards for recovered active live orders that lack one, and books the fills
that the recovered checkpoint already contains. A restart never clears a
guard.

Alerts: an unresolved order logs a WARNING after 2 minutes and an ERROR after
15 minutes, once per level. The reconciler heartbeat
(`system.heartbeats.reconciler.{exchange}`) turns WARNING or ERROR at the same
ages. Its meta carries `unresolved_order_count`,
`oldest_unresolved_order_seconds` and up to ten
`unresolved_client_order_ids`.

Runbook for a guard that stays unresolved:

1. Read the client order id from the alert or the heartbeat meta.
2. Check the order at the venue: is it open, and what quantity did it fill?
3. If it is open, cancel it at the venue and wait for the next sweep.
4. If the venue's fill does not match the booked position, repair the
   position first.
5. Once the position is right, release the guard with
   [`snapper order-resolution-reset`](cli.md#order-resolution-reset). Run it
   with `--dry-run` first.

Orders that were partially filled and still open when this guard was
deployed have no booked fills to prove against, by design: they stay guarded
until the venue position is checked and this reset is run. Holds
(`rejection_contradicted`, `fill_without_exec_id`, `recovery_review`) also
need this reset.

### Private fill-stream supervision

The private execution (fills) WebSocket in each executor is supervised,
not spawned once. Previously any termination of that stream — typically
SDK reconnect-budget exhaustion after ~2 min (Futures) / ~5 min (Spot)
of network outage — left fills permanently dark while the executor kept
reporting RUNNING until a manual restart: Futures surfaced a single
error line, Spot exited silently and kept treating the dead client as
connected, blocking any rebuild. Now:

- **Death is detectable.** A Spot stream whose connection is terminally
  lost raises instead of ending cleanly and closes the poisoned client,
  and on both venues ensure-connected rebuilds a slot holding a
  terminally-failed client instead of returning it as connected. The
  Spot private subscribe send is bounded by a 5 s timeout
  (`_SDK_SEND_TIMEOUT_S`) so a wedged socket fails the attempt fast
  instead of hanging the resubscribe.
- **A supervisor respawns dead streams.** Any termination — a clean
  generator return included — triggers a respawn with capped jittered
  exponential backoff (1→60 s); it never abandons the stream. A stream
  that ran healthy for 5+ minutes resets the backoff so an old
  incident's ceiling is not inherited by the next blip.
- **The dark window is healed before re-entry.** Every post-death
  respawn first runs a best-effort reconciliation pass (serialized with
  the periodic 60 s cycle so two concurrent cycles cannot double-emit
  the same corrective fill), then resubscribes.
- **Resubscribe is idempotent.** Spot subscribes without order/trade
  snapshots and Futures drops `fills_snapshot` frames at the source, so
  neither a supervised respawn nor an SDK in-budget reconnect replays
  already-booked fills.
- **Per-order fill booking is atomic.** A per-order lock plus exec-id
  dedupe serializes booking across the live stream, recon corrective
  fills, and cancel handling, so concurrent paths cannot double-book a
  fill, and a publish failure no longer silently corrupts fill tracking
  (the gap is re-absorbed by later frames or the recon corrective).

During a private WS outage expect recurring executor-log warnings —
`Execution stream died (...) - respawn #N after Ns backoff` or
`Execution stream returned cleanly - respawn #N ...` — that is the
supervisor retrying; no manual restart is needed, and fills plus the
dark-window gap reconcile automatically once connectivity returns. The
supervisor exits permanently only on shutdown and on venues without
WebSocket execution streaming, where the 60 s reconciliation loop is
the only fill source.

### Recovery-time corrective fills

Executor startup recovery no longer re-baselines fill tracking to the
venue's current cumulative (which silently swallowed every fill that
landed while the stack was down). Instead, recovery reads both truth
planes per order — the durable `venue_events` fill rows and the
`executions` log (rows exist only for successfully published fills) —
seeds the committed and durable watermarks from what each plane proves,
republishes recorded-but-unpublished fills through the normal pipeline
under their original exec ids (every consumer dedupes by exec id, so
this is idempotent; when the published plane cannot be proven by exec id
the order is blocked instead, see below), and emits the remaining venue-ahead gap as a recon
corrective with a deterministic id (`recon-{order}-c{cum}`), so repeated
restarts and publish retries converge instead of double-applying.
Orders that went terminal during the downtime get their fill gap healed
BEFORE the terminal event is projected. Orders the venue cannot verify
at startup are parked in tracking with DB-derived seeds — the 60s recon
loop retries them every cycle instead of dropping them. If the durable
`venue_events` plane is unreadable for an order, recovery blocks the order
instead of seeding from a venue snapshot (a stale snapshot would re-book
already-published fills) and retries the proof each reconciliation cycle.

#### Blocked fill recovery

Republishing a recorded fill is exact only because consumers dedupe it by
its own exec id. Recovery therefore republishes only when every published
quantity in `executions` is explained by the `venue_events` fill row with
the same exec id. At startup recovery and at ghost adoption, the executor
blocks the order instead when any of these holds:

- the `venue_events` read failed;
- the `executions` read failed (the recovery read is clock-free, so venue
    timestamps ahead of the local clock do not cause false blocks);
- an execution row has no exec id (legacy history);
- an execution published more than its own fill row, or has no fill row at
    all. A cumulative poll or a reconciliation corrective absorbed an
    earlier fill's quantity under another id;
- at startup recovery or ghost adoption, the order row's `filled_size` is
    larger than the sum of the order's `executions`. Only a successful
    publish writes `filled_size`, so the difference was published, for
    example by a corrective that absorbed a recorded fill and then lost its
    execution insert. Replaying that recorded fill would book it twice.

A blocked order publishes nothing more: no replay, no corrective, and no
terminal. Live fills for it are written to `venue_events` without
publishing when the fill carries an exec id, the recorded plane was readable,
and the fill's cumulative is provable; duplicate exec ids already in
`venue_events` are skipped, and id-less live fills, fills arriving while
`venue_events` was unread, or delta-only fills arriving behind a `recon-*`
or id-less durable row are kept in unresolved fill frames instead of being
recorded against an unproven watermark. Duplicate bookings cannot
happen; the cost is a stalled order. The executor logs
`Fill recovery BLOCKED for <client_order_id>` at CRITICAL. While the order
stays blocked, its heartbeat is WARNING with the reason
`fill recovery blocked orders: N`, and each 60 s reconciliation pass logs
`Fill recovery still BLOCKED` at ERROR. A confirmed cancel or a stream
terminal is held as well, so the engine's in-flight guard for the order
stays held.

Each reconciliation pass retries the proof. The pre-check reads both durable
planes outside the order's fill lock within a 10 s timeout so a degraded
database cannot stall live fills; only a passing pre-check acquires the fill
lock and re-checks the proof. The block lifts by itself only when that fresh
read proves the prefix by exec id and the `executions` explain the
`filled_size` read at startup or adoption. A venue snapshot never lifts a
block, so a stale or zero snapshot cannot clear it and then let a corrective
book a published fill again. A transient `venue_events` or `executions` read
failure usually clears this way. Recovery then replays the unpublished rows
under their own ids while holding the fill lock, drains any retained
cumulative frames for that order, and only then lets the gap corrective book
the remaining venue-ahead delta once under its stable `recon-{order}-c{cum}`
id.

To clear a block that does not lift by itself:

1. Compare the order's `executions` rows, its `venue_events` fill rows and
    the venue's own fill history. Work out which fills reached the engine.
2. Repair the `executions` plane until each published fill has a row with
    its exec id and the size of its own fill row. Insert the row of a fill
    that published but lost its insert. Re-attribute an absorbing
    corrective or poll to the fills it covered. Book any fill that never
    reached the engine through the usual manual-correction path.
3. Leave the executor running for the next reconciliation pass, or restart
    it only after checking the heartbeat for `unresolved fill frames: N`
    (retained frames live in memory only, so a restart discards any that have
    not yet written to `venue_events`; reconcile them from the venue's fill
    history if a restart is unavoidable). Once the proof holds, the block
    lifts and the log shows `Fill recovery unblocked for <client_order_id>`.

#### Confirmed cancels with unbooked fills

A venue-confirmed cancel or a stream `canceled` / `expired` terminal ends
tracking only when every queued fill has published, no unresolved fill frames
remain for the order, and the booked quantity
covers the highest filled quantity reported by the cancel response or stream
frame. While fills remain unbooked, unresolved fill frames remain, or recovery
is blocked, the executor logs
`Cancel for <client_order_id> HELD: the cancel reports ...` at ERROR (or holds
the stream terminal), withholds the `CANCELLED` / `EXPIRED` event, and keeps
the order tracked so reconciliation books the remainder first. Once the
booked cumulative covers what the venue reported, the `order_terminal` row
records the venue-proven `cum_fill_size` (or `NULL` when the venue reported no
proven final total) and the terminal publishes. If draining
queued fills completes the order before the terminal runs, the order closes
as filled and no cancel terminal is recorded or published.

#### Unbookable cancel fill

On native Kraken Futures inventory reconciliation, no synthetic corrective
fill exists to book a remainder reported only in a cancel response or stream
cancel. When `cancel_reported_filled` stays above the booked quantity on
that path, the executor logs a CRITICAL alert once
(`Native reconciliation cannot book the cancel fill of <client_order_id>`),
keeps the order tracked, and holds its terminal so the reported fill is not
silently dropped. Reconcile the venue fill history manually (or wait for the
venue fill frame to arrive and book); once the booked cumulative catches up,
the next reconciliation pass publishes the withheld `CANCELLED` event and
ends tracking.

#### Unresolved fill frames

Fill frames are never dropped when correlation cannot book them safely:

- a frame whose holder changed across all fill-lock correlation attempts;
- a frame with unbooked quantity whose tracking ended while it waited on the
    fill lock (frames already covered by the former holder's published exec
    id or cumulative are discarded as duplicates);
- a live fill arriving while fill recovery is blocked without an exec id,
    with an unread `venue_events` plane, or as a delta-only fill behind
    a `recon-*` or id-less durable row.

Such frames are kept in `_unresolved_fill_frames` in memory with no TTL while
the executor process lives (they are NOT persisted to disk, so restarting the
executor discards them — inspect heartbeat warnings before restarting), logged
at CRITICAL (`kept as an unresolved fill`), and surface in executor heartbeat
warnings as `unresolved fill frames: N`. Reconciliation drains kept frames
that carry an absolute `cum_qty` under the order's fill lock once the order is
tracked and unblocked (immediately upon unblock, before any subsequent live
fill can book ahead of them, and on each reconciliation pass), keeping each
frame retained until its durable write and booking settle so a transient
database or publish failure never loses its original exec id or fee. While any
unresolved fill frame remains for an order, live fills are retained behind it
instead of overtaking it, fill-gap reconciliation defers without emitting a
synthetic `recon-*` corrective, and cancel or disappeared-order terminals stay
held so the retained frame is never overwritten or orphaned. A retained
delta-only head (`cum_qty is None`) retires automatically once its exact
`exec_id` is proven published (draining `unpublished_fills` first when that
same `exec_id` is queued). Any remaining unproven delta-only head — for
example behind a `recon-*` corrective that does not carry the venue trade's
`exec_id` — stays fail-closed so the executor can neither double-book nor
silently drop a distinct fill of the same size.

To release an order held by an unproven delta-only frame:

1. Inspect the CRITICAL `kept as an unresolved fill` log lines for the order
    and compare them with `executions`, `venue_events`, and the venue's own
    fill history.
2. Confirm whether an existing `recon-*` corrective already covers each
    retained frame, and book any genuinely missing fill through the manual
    reconciliation path.
3. Once every retained frame for the executor's tracked orders is accounted
    for, restart the executor. Startup recovery re-seeds tracking from
    durable database rows and live venue state with a clean in-memory
    `_unresolved_fill_frames` map, allowing reconciliation and terminal
    projection to resume.

### An executor that waits for its venue at the start

The Futures executor checks its key and reads its account before it takes an
order. If Kraken is away at that moment, the executor waits inside its start. It
tries again after 5, 10 and 20 seconds, and then every 30 seconds, or after the
time that Kraken names (at most 10 minutes). It waits only for:

- a timeout or a connection that breaks off,
- HTTP 429 and every 5xx,
- an answer with the exact error `apiLimitExceeded`, `Unavailable` or
    `unavailable`.

Everything else ends the start as before, for example a refused key. After six
failed starts the launcher parks the executor, and somebody has to start it again.

After a minute the waiting executor reports an error with
`degraded_code: start_unfinished`, and repeats it with every heartbeat until the
start is over:

- The trader holds back new orders of strategies for this wallet at this venue. An
    order that you place yourself isn't held back: it waits for the executor.
- `GET /api/health` shows `error`.
- The administrators get the system alert, for example "start not finished after
    75s, venue away or busy (timeout). A timed close can be overdue".

The last sentence is the important one: while the executor waits, the
[Futures loop](#futures-target-keeper) can't close a position at its time. If the
outage goes on past the time of a close and Kraken's website works, you can close
the position there by hand. The loop then reports `position_missing`.

Once Kraken answers, the executor goes on by itself:

1. The Futures loop makes its first pass and closes what is overdue. Commands wait
    for this pass, but not longer than 10 seconds, because one of them can be an exit.
    So this order is best effort. If the pass takes longer, or can't read an open
    position, every command goes on after that time, and a new order can go before an
    overdue close. The log says so then. The heartbeat warns
    `no complete pass yet, commands don't wait for it` until a pass has read everything.
2. Commands that came in the meantime are worked through. A cancel is carried out.
    A submit older than `TRADE_COMMAND_DISPATCH_TTL_S` is refused, not sent. If you
    have switched that limit off, old orders are sent too.
3. The trader lets new orders of strategies through again after two good
    reconciliations, when the executor has also stayed healthy for ten seconds.

So an order that you place yourself can go before the first good reconciliation, if it
is younger than the limit in step 2. The STOP and the limits for live trading apply to
it as always.

There is nothing to restart. A stop ends a pause at once. A try that is under way
ends first, which can take half a minute. A command that waits for the first pass
isn't carried out after a stop.

If Kraken works for others and the alert stays, look at the reason in it and check
the network and the VPN route of the executor. An alert without a reason usually
means that Kraken's public list of markets can't be read. The executor needs it
first and asks for it every 5 seconds.

The Spot executor makes no such check in its start. If its start takes longer than
a minute for another reason, it reports the same code.

### Executor task supervision and service restarts

Every executor core loop (order handler, reconciliation, heartbeat —
plus the fill stream covered above) runs under an in-process
supervisor: a loop that dies (exception or unexpected clean return)
respawns with capped jittered backoff (1s doubling to 60s; a 5-minute
healthy run resets it), preserving all in-memory order state. The order
handler's supervisor rebuilds its SUB socket before re-entry; poison
frames (already consumed by ZMQ) are logged and skipped, never
respawn-looped. Reconciliation cycles are bounded (300s) so a hung
venue call cannot hold the recon lock forever, and parked-UNKNOWN
verification is fairness-capped (3 per cycle, index-rotated) so a large
parked set cannot starve its tail. On the core loops (order handler,
reconciliation, heartbeat — the fill stream's supervisor only backs
off, it never escalates), a death streak older than 25 minutes
escalates: the whole service crashes out of `start()` (siblings
cancelled, sockets closed) and the process launcher — whose
task-completion handler now drives the same restart watchdog as native
subprocesses — rebuilds a FRESH instance, made safe by recovery-time
corrective fills. The escalation ceiling deliberately exceeds the
launcher's healthy-uptime reset, so escalations retry forever at a slow
cadence instead of exhausting the restart budget; only fast startup
crash-loops, for example with bad credentials, park the executor after
the budget. If the database is away while the executor reads its settings
and credentials or stores its first account read, the start doesn't count.

Executor heartbeats report derived health, not a hardcoded HEALTHY:
each beat is computed from the supervised-loop seams, so degradation
pages operators through the existing system-degradation alert
(`critical_system_error`: 3 consecutive non-HEALTHY beats, deduped to
about one page per hour per instance) instead of staying green while a
loop is dead. An active death streak reports WARNING from its second
death and ERROR once the streak is 10 minutes old (well before the
25-minute escalation); a reconciliation loop with no completed pass
for 5 / 15 minutes reports WARNING / ERROR (recon swallows per-cycle
faults by design, so only its progress clock can expose a recon that
fails forever without dying); an order command stuck in flight for
2 / 10 minutes reports WARNING / ERROR (a wedged handler neither dies
nor progresses); an unhealed accept-event backlog, confirmed cancel
terminals not yet recorded, or parked-UNKNOWN submits report WARNING. The executor heartbeat's `lag_ms` is the age
of the last successful reconciliation pass. Per-wallet executor
instances publish on per-wallet heartbeat topics
(`system.heartbeats.executor.{exchange}.{wallet_short}`), and the
alert rule parses those — previously per-wallet executor heartbeats
were silently discarded, so a degraded executor could never page.

A heartbeat can also carry `meta.degraded_code`. Each code is deduplicated
as its own episode, so one problem does not hide another on the same
instance. `exit_unsettled`, a live position whose exit does not complete,
pages again every `EXIT_UNSETTLED_REMINDER_SECONDS` (15 minutes by default)
until it clears. Every other code follows the normal limit.

`signal_write_hung` means that the database didn't answer within 10 seconds while
a strategy stored a signal. The strategy goes on. The code clears when a later
signal is stored, or two hours after the last write that took too long. If the
strategy reports a problem of its own or a missing candle at the same time, the
heartbeat has the code of that one and the reason names both.

When a live strategy blocks an opening or position-increasing signal on a live
candle that closed past `LIVE_ENTRY_CANDLE_MAX_AGE` (five minutes by default,
or `params["max_live_entry_candle_age_seconds"]`) — or whose close age cannot be
verified — it publishes `late_candle_entry_skipped` directly on
`bus.strategy_late_candle_entry` instead of sharing the single heartbeat
degradation slot or its one-hour reopen floor. Closes and proven reductions go
through, opposite-side flips flatten to close the old position, repeated
standing targets stay silent, and each distinct late candle window alerts
wallet owners and `read:system_status` observers immediately.

`exit_unsettled`, `no_fresh_price`, `position_unguarded` and
`unowned_position` mean a live position may have no working stop or exit. Those alerts are safety-critical and are
delivered during quiet hours; every other code respects them.

A parked executor is paged, not just logged: on giving up, the
launcher speaks for the dead instance on its own per-wallet heartbeat
topic with a synthetic 3-frame ERROR burst, re-bursting hourly while
the instance stays parked — the page is level-triggered (a notify
restart that loses one burst is healed by the next) while the alert
dedup still caps it at about one page per hour. A successful (re)start
or a successful deliberate stop unparks the instance and cancels the
burst. `GET /health` additionally reports ERROR while any process is
parked — checked before every other branch, including API-only mode —
as the backstop for a lost burst.

#### Missing closed strategy candles

Set `missing_candle_alert` to the JSON boolean `true` in a strategy's
existing `params` to monitor exact `market.kraken.<symbol>.candles.<timeframe>`
subscriptions on its next start. For `strategy_heartbeat_consult_btc_1h`,
add `"missing_candle_alert": true` alongside the existing keys in
`params`. The paper strategy reads the live Kraken BTC-USD hourly topic.
The option defaults to off. It covers the aggregator's `5m`, `15m`, `30m`,
`1h`, `4h`, and `1d` topics. Tokenized equities, prefixes, ticks, trades,
replay topics, backtests, and one-shot strategies are outside this alert's scope.
With `candle_forward_fill` disabled (the default), a thinly traded pair can
produce no candle for a window with no trades. Enable this alert only for
pairs that are expected to produce a candle in every monitored window.

The first expected candle is the first full UTC window after warmup and
subscription. Daily candles close at midnight UTC. A candle becomes
overdue 20 minutes after close, five minutes beyond the publisher's
15-minute recovery limit. The strategy heartbeat flags the earliest
overdue close with `missing_closed_candle`. The `critical_system_error`
notification shows that topic, its UTC close, and how many other topics
are affected. The alert follows the normal three-heartbeat gate, episode
deduplication, and quiet hours. Data lag and a problem that the strategy
reports itself take precedence over the missing-candle code. A slow signal
write (`signal_write_hung`) doesn't.

Each topic retains receipts for its 64 most recent windows. An active gap
keeps its first missed close until delivery reaches at least the latest due
window and every window between the latest due window and the newest
receipt is accounted for. The gap then clears when either all due candles
in the gap have arrived or four published heartbeats have carried the
missing-candle code. Each of those heartbeats counts for all active topics.
The fourth heartbeat allows for one lost frame at the notification rule's
three-beat gate.
This alert reports delivery health only and leaves trading and process
operation unchanged.

### Fault-injection testing

`scripts/resilience_fault_injection.py` simulates a real exchange outage and
asserts recovery. It drops outbound HTTPS (:443) **inside the feed container's
network namespace** with a throwaway privileged helper
(`docker run --net=container:<feed> --cap-add=NET_ADMIN`), holds the outage,
restores it, and measures candle-freshness recovery against the SLA. Only :443
is dropped, so the ZMQ bus and DB writes keep working — the outage is
market-data only (order execution, a separate container, is unaffected).

The harness targets the feed's own network namespace because the runtime
image lacks `iptables`. To exercise a tunnel-routed Kraken feed, target
the connections to `snapper-egress` SOCKS ports.
Restore is safety-critical and proven, not best-effort: every step is
exit-code-checked, the helper runs a prebuilt `snapper-fault-helper` image (no
package install while the link is down), removal is proven with `iptables -C`,
and if removal cannot be proven the feed container is recreated (fresh netns)
and re-verified — the harness raises loudly rather than reporting an uncertain
restore. It builds the helper image on first run.

```bash
# Default: drop the feed's :443 for 180 s, expect spot+futures back within 180 s.
DB_URL=... python scripts/resilience_fault_injection.py --hold-s 180

# Longer outage + a wider recovery SLA (e.g. validating the dark-feed watchdog).
DB_URL=... python scripts/resilience_fault_injection.py --hold-s 900 --sla-s 600

# Freshness bar vs SLA: --fresh-s is HOW FRESH the newest candle must be to
# count as recovered; --sla-s is the wall-clock budget for getting there.
DB_URL=... python scripts/resilience_fault_injection.py --hold-s 240 --sla-s 360 --fresh-s 120

# Override the target container, port, or verified exchanges.
DB_URL=... python scripts/resilience_fault_injection.py \
    --container snapper-feed --port 443 --exchanges kraken,kraken_futures
```

Run it in a low-impact window — it darkens live market data for the hold
duration.

### Egress routing for feeds (`feed_egress_enabled`)

Set `feed_egress_enabled=true` to load the configured VPN routes in
each feed publisher subprocess. The public Kraken WebSocket and REST
paths and Walutomat HTTP polling require a public VPN route by default.
The configured `private_fallback_route_id` is reserved for private traffic.
With the pool disabled or unavailable, public feeds wait in process.

1. Recreate `snapper-egress` and wait for HTTP 200 from `/ready-public`.
2. Recreate `snapper-feed` and `snapper-strategies` after public readiness.
3. In `snapper-feed`, confirm `ss -tnp` shows connections to the sidecar's
    SOCKS ports. Check `traffic_class=public` selections and the public VPN
    wait logs when investigating feed gaps.

This order reduces the feed gap. A feed that starts while the sidecar is
coming up can still recover in process. Transient startup probe failures
quarantine the affected VPN routes for 30 seconds, then the feed retries.

See the [egress runbook](snapper-egress.md#deploy-ordering-and-one-shot-snapshots)
for the readiness probe and one-shot snapshot behavior.

### Executor egress

Executors use the private whitelisted IP by default for orders, account
calls, and the catalog and ticker reads they need for trading. Executor
startup and order submission are independent of public VPN readiness.
To prefer a VPN route for executor traffic, set the standalone database
setting `executor_egress_via_vpn_pool` to the JSON boolean `true` and
restart the executors. The default is `false`. Keep the private route
whitelisted for use when the pool has no eligible VPN route or the VPN
fails before an HTTP request is sent.

#### Dev-only public direct access

**Production never sets this.** On a dev host, set the standalone DB
setting `public_direct_allowed` to the JSON boolean `true` and restart
the processes that should use it. The default is `false`. If there is
no usable public VPN, a new public reservation can then go direct from
the host's own IP, even with an absent, invalid, or disabled pool.
Each opted-in process warns at startup and logs a warning per exchange
when a new fallback episode first uses direct. An available public VPN
takes precedence on the next reservation.

### Spot candle source (`spot_candle_source`)

By default the Kraken Spot feed reads live 1m candles from the venue-native
`ohlc:1m` WebSocket channel (`spot_candle_source=native`). Set the
`spot_candle_source` setting to `trade_built` to switch the live Spot 1m
source to candles synthesized locally from the already-consumed spot trade
stream: the publisher then consumes
`KrakenExchangeClient.subscribe_trade_built_candles` and **drops** the
`ohlc:1m` subscription entirely (the native-candle subscription set goes
empty — a bandwidth saving), tagging the persisted rows `source='calculated'`
instead of `source='native'`.

The setting value is read at feed startup, where the Spot 1m subscription
(native `ohlc:1m` vs the trade-built stream) is established once — so **a flip
only takes effect after a `snapper-feed` restart**. A live settings broadcast
over ZMQ (`_handle_settings_update`) refreshes the publisher's cached value but
does **not** re-establish the subscription, so it cannot switch the live source
on its own; always restart the feed. Roll it out cautiously:

1. Set `spot_candle_source=trade_built`.
2. Restart `snapper-feed` (required — the subscription source is fixed at
    startup; the live ZMQ broadcast updates the cached value only).
3. Verify live Spot 1m rows are landing with `source='calculated'`, that no
    new native `ohlc:1m` subscription is opened (the native-candle
    subscription set is empty), and that the feed stays healthy.
4. Note the illiquid-pair tradeoff: a minute with zero trades emits **no**
    base 1m bar, and `candle_forward_fill` fills only higher timeframes — not
    the base 1m — so thinly-traded pairs will show 1m gaps that the native
    `ohlc:1m` channel would have carried.
5. Revert instantly by setting `spot_candle_source=native` and restarting the
    feed. The default is `native`.

In `trade_built` mode the live consumer reads
`KrakenExchangeClient.subscribe_trade_built_stream`, which also yields
completion marks and breaks. Minute completion and the higher-timeframe seal
follow those marks while `spot_completion_follows_consumer` is on (the
default), so a lagging consumer is never overtaken by its own flat bars or
seals; see `docs/messaging.md`. To watch it, read `meta.venue.trade_candles` on
the feed heartbeat:

1. `state` is `progress`, and `completed_through` advances every minute.
2. `producer_alive` is true. `last_tick_age_s` stays near one second; a warning
    is logged at most once a minute when a live producer stops ticking for more
    than 10 s.
3. `queue_depth`, `consumer_lag_s` and `consumer_lag_max_s` show the backlog.
    `overflows`, `discards` and `lost_bars` stay at 0 in normal operation.
4. When `completed_through` stays more than three minutes behind, the market-data
    watchdog sends an alert, and one message when the feed has caught up; see
    [observability.md](observability.md#late-candles-of-a-feed-that-still-moves).

Rollback, without a restart: `spot_completion_follows_consumer=false` returns
the sweep and the flush to the wall clock, and windows to processing-time
authors, from the next call. `trade_built_max_consumer_lag_seconds=0`, the
default, disables lag discards.

## Per-wallet executors

Executor process configs are templates named `executor_<exchange>`.
At runtime, `ProcessLauncherService` spawns one instance per active
`wallet_credentials` row, named `executor_<exchange>_w<wallet_short>`.
Those instances load credentials through `CredentialResolver` and ignore
commands for other wallets. Operators should start/stop the generated
wallet instances, not the bare templates.

When provisioning or rotating a live Kraken Spot wallet key, use the
[Kraken Spot API key permissions](configuration.md#kraken-spot-api-key-permissions).

### Futures target keeper

The executor of a Kraken Futures wallet also runs the loop that holds what a
paper strategy decided, see its
[settings](configuration.md#futures-target-keeper). Every order and every answer
is a row in `futures_keeper_records`. While the switch is `off` and nothing is
open, the loop reads the database once a minute and asks Kraken nothing.

The heartbeat of the executor turns to `WARNING` when the loop needs somebody.
Each reason begins with `futures keeper`. `last pass … ago` means that the loop
has stood still for five minutes or more. `the database doesn't answer` means
that it can't read its settings or records. It then opens nothing, and it closes
strategy and CLI positions from memory; a position opened from the browser waits
until the database answers again so its account check can complete. All other
reasons name the contract, the mode and one of these codes:

| Code | Meaning |
| ---- | ------- |
| `still_open` | The position should have been closed by now. The owners also get an alert every 15 minutes. |
| `closing_fails` | At least three closing orders haven't closed the position. |
| `reduce_only_ignored` | Kraken executed a closing order and didn't confirm that it could only reduce. The loop has turned its switch off and sends no order until the executor restarts. Look at the account first. A restart remembers only the switch, if the database could store it: the loop opens nothing, but it goes on closing what it holds, never more than Kraken shows or its records allow. |
| `foreign_position` | Kraken shows a position that the loop's records don't explain. |
| `position_missing` | Kraken shows no position although the loop holds one. |
| `opening_unanswered` | Nobody knows whether the opening order was executed. The loop looks for its fills. |
| `opening_failed` | No opening order of this round was executed. |
| `result_unknown` | The round is over, but the records don't say what it traded. |
| `loss_limit_reached` | The wallet-and-mode loss limit stopped openings. Two breaching reads within two minutes latch the guard. |
| `loss_foreign_position` | A futures position was opened outside the keeper. New live openings are blocked from the first unexplained look. The owner gets one page per episode after the size is steady and keeper orders have settled. For unsupported contracts, two consecutive looks confirm the exposure. |
| `loss_result_unreadable` | The combined risk has been unknown for five minutes. The owner gets an alert, and unknown risk blocks new openings from the first unreadable observation. |
| `loss_guard_failed` | Loss accounting failed unexpectedly. The pass blocks openings and the loop retries on the next pass. |
| `loss_guard_timeout` | Loss accounting exceeded the shared five-second budget for both modes. Openings wait for fresh evidence. |
| `loss_account_mismatch` | The selected Kraken account or environment differs from the one bound to the loss guard. The owner gets an alert and openings stay blocked. |
| `loss_fx_fallback` | A held position uses the USD fallback for the loss ceiling because a fresh EUR/USD rate is unavailable. |
| `clocks_differ` | Our clock and Kraken's clock are too far apart. |
| `kraken_unreadable` | Kraken's position couldn't be read several times in a row. |
| `bad_settings` | The target or the last request isn't valid, so nothing is opened. |
| `records_unsaved` | The database doesn't have all records yet. The loop tries again in every pass. |
| `records_unread` | The newest records couldn't be read. The loop goes on with those that it remembers. |
| `manual_dispatch_refused` | A durable close for a browser-opened round is waiting for the executor to load a verified credential matching the opening's original native account and environment. Restore that credential and restart the executor to resume the close. |
| `step_failed` | The loop met an unknown error. The log has the details. |

`snapper futures-keeper status` shows the settings, open positions and results, see
[the commands](cli.md#futures-target-keeper).

Run the fee comparison for one finished live round.

```bash
snapper futures-keeper round-fee --wallet WALLET_UUID --instrument BTC-USD-PERP --day YYYY-MM-DD
```

Use the plan's trading date and add `--round-number N` for a manual round.
The command resolves the wallet's active Kraken Futures credential the way the
executor does. It uses the credential's demo or production environment and
defaults to production for credentials that omit the environment.

The JSON output shows `estimated_fee_usd` beside `real_fee_usd`. The estimate
uses 0.05% of the executed value recorded by the keeper. The real fee is what
Kraken's account log booked for the round's executions. Kraken rounds each fee to
0.0001 USD, so the two can differ a little. A zero or negative real fee is a
verified zero charge or rebate. Funding isn't part of it.

`null` means that the real fee isn't proven. `real_fee_status` says why:

| Status | Meaning |
| --- | --- |
| `verified` | Both histories name the same fee for every execution, apart from rounding, and the balance agrees with it. |
| `unknown` | The keeper itself doesn't know how the round ended. |
| `missing_account_binding` | The round has no saved Kraken account. |
| `wallet_credential_unavailable` | The wallet has no usable Kraken Futures key. |
| `history_access_denied` | Kraken refuses this key to read the account history. |
| `history_unreadable` | Kraken didn't answer, or its answer contradicts itself. The warning in the output names the problem. |
| `execution_missing`, `entry_missing`, `trade_unclear`, `other_currency` | The history doesn't prove the trades, see [the table below](#funding-of-the-live-rounds). |

The lookup follows executor egress policy in the CLI process. It uses the private
route by default, or tries the configured executor VPN path first when opted in.
The history connection has no nonce and is separate from the keeper's clients.
The lookup reads the executions and the account log from the full hour before the
round until the one after it, with up to four and ten pages.
It can delay other readers that use Kraken's [history request budget][kraken-history-budget].
Keeper order requests and fill recovery use the separate derivatives budget.
The fee comparison is read-only and serves operator review. Trading and loss
accounting continue to use their existing journal evidence.

#### Funding of the live rounds

Kraken books funding at every full hour while a position is open. The Kraken
Futures executor reads these bookings in a task of its own, apart from the
keeper's loop. It sends no order, and no order waits for it. The task needs a
key that may read the account history, like `round-fee`.

- **When:** two minutes after every full hour, for each live round that was open.
    The first full hour after the end of a round brings its last booking. If
    Kraken's own time of the last trade is already past that hour, the next one
    does. One pass per minute reads one round, which uses about 4 of the 100
    tokens that Kraken grants for history requests in 10 minutes.
- **What counts:** only funding in USD that Kraken's log names for the contract
    while the round held the position. The position has to start and end at zero,
    and nobody else may trade the contract in between. The booking of a full hour
    is for the round that was open at that hour, also if Kraken writes it a minute
    later, when another round may be open.
- **When it is complete:** every execution has its entry in money and its entry for
    the position. Profit, fee and funding explain each change of the balance, and
    profit and fee are the ones of the execution. All of it is in one margin
    account, and each entry there in USD begins with the balance that the one
    before left. So no booking is missing. Otherwise the amount stays `partial` or
    `unassigned`.
- **Small positions:** Kraken rounds every amount to 0.0001 USD and books nothing
    if that gives zero. So a small position can be open over a full hour and have
    no funding at all. Its reading is complete with zero. The profit and the fee of
    a trade are rounded one by one, so the checks can't see less than 0.0002 USD in
    one trade.
- **Where:** `futures_keeper_round_funding` holds one row per round with Kraken's
    ID and time of every booking, the executions with their prices and booked
    fees, and the part of the log that was read. A complete reading is final. A
    failed one changes nothing. If the log contradicts the round, the earlier sum
    goes, because it would only mislead.
- **After a failure** the task waits 10 minutes, then twice as long each time, at
    most 320 minutes. Rounds that ended within the last 14 days are caught up,
    also after a restart.

The rounds show the amount in `GET /api/orders/futures-keeper-rounds`, on the
Orders page and in the MCP tool `list_futures_keeper_rounds`. The loss guard
doesn't use the funding. The log line
`Futures funding: round <ID> is <status> <reason>` names what is missing, without
an amount:

| Status | Reason | Meaning |
| --- | --- | --- |
| `partial` | `round_open` | The round still holds its position. |
| `partial` | `hour_open` | The first full hour after Kraken's time of the last trade isn't over yet. |
| `partial` | `balance_gap` | The balance in USD changed between two entries, so the log lacks one. Or the round's entries don't name one margin account, so a missing one wouldn't show. |
| `partial` | `execution_missing` | Kraken's history lacks an execution of our orders. |
| `partial` | `entry_missing` | The log lacks an entry of a trade. |
| `partial` | `entry_unclear` | The log has an amount that is neither an hour nor a trade, a booking for an hour before the opening or without its balance, or a profit that the prices don't give. |
| `unassigned` | `trade_unclear` | The entries of a trade contradict each other or the execution, for example its fee, or they name no fee. |
| `unassigned` | `other_currency` | An amount isn't in USD, or its entry doesn't say so. |
| `unassigned` | `contract_missing` | Funding names no contract. |
| `unassigned` | `position_before` | There was a position before the round. |
| `unassigned` | `foreign_trade` | Somebody else traded the contract during the round. |
| `unassigned` | `position_left` | There is a position after the round. |
| `unassigned` | `shared_hour` | The last booking can belong to another position, or to both. |

[kraken-history-budget]: https://docs.kraken.com/exchange/guides/futures/ratelimits

The guard applies one limit across all keeper contracts in each wallet and mode.
Use one Snapper wallet per Kraken Futures account. Two Snapper wallets with
keys for the same Kraken account each have their own loss limit.
It adds finished P&L, realized partial P&L, open P&L at Kraken marks, and paid
and estimated exit fees. While Kraken's fill is absent from the journal, the
guard estimates the execution fee at 0.05% of the executed value. The stored
fill fee replaces that estimate. Funding is excluded. The guard uses the strictest
configured USD limit and an owner ceiling of EUR 10 at Snapper's conservative fresh rate.
Without fresh FX the owner ceiling is USD 8. Large price moves, slippage and
downtime can make the eventual loss exceed the threshold.

A first breach blocks openings. Two breaching reads within two minutes persist
the latch, including when a failed read falls between them. The keeper switches
live mode from `on` to `off` only if that trip and switch still match. The owner
is paged on the first notifier scan and again every five minutes while a
position may still be open. The timed close, explicit close and flat requests,
and strategy change of side follow their ordinary rules.

Another executor of the same wallet can store an unknown loss result or an
account mismatch while this one prepares an opening. The keeper then refuses
to claim the order, or lets the claimed order expire unsent at its final check.
A later pass opens only after its own fresh evidence has replaced what was
stored. Closes never wait for the loss guard.

An opening that already passed its final check can still leave for up to
20 seconds after a STOP, switch-off or loss breach. The keeper checks the
wallet position age when it decides to open. If the positions have aged during
the account read, the keeper can refresh them once. The refresh must confirm
the same wallet inventory and preserves the age of the marks used for the loss
calculation. Before each POST, the keeper checks
both the time since the opening claim and the 20-second deadline measured
from the earliest read used in that decision. Kraken's processing deadline
also respects that cutoff. An opening that never left because its evidence
expired is retried with fresh evidence within the opening window.

To leave a contract unconfigured, omit its entry in `futures_keeper_targets`
or set the entry to `null`. Any other invalid entry, including
`{"enabled": false}`, blocks openings in every contract in that mode.

The latch survives restart and credential rotation on the same verified Kraken
account and environment. A different account or environment blocks openings
and pages the owner. For a finished round with missing P&L, the guard pages once
and counts its fees and last proven open loss. With no proven loss, openings
stay blocked until the operator explicitly accepts that round or its result
is reconciled. A reset targets the exact active trip and audits the operator,
reason and settled baseline. The selected mode must be disabled and stays
disabled after the reset. If the journal or guard is busy, retry the reset.

### Release check

After releasing the keeper update and before the next opening time, run
`snapper futures-keeper status`. If the switch was turned off for the upgrade,
check status before re-enabling it and again after restoring the intended mode.
For a healthy, enabled wallet with no keeper history, the relevant fields
look like this example with a made-up wallet ID.

```json
{
  "switch": "on",
  "live_obstacle": null,
  "contracts": [],
  "loss_scopes": [
    {
      "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
      "mode": "live",
      "active_trip_at": null,
      "account_mismatch": false,
      "foreign_position_since": null,
      "unknown_rounds": []
    },
    {
      "wallet_public_id": "01975a8b-3c7d-7000-8000-aaaaaaaaaaaa",
      "mode": "dry_run",
      "active_trip_at": null,
      "account_mismatch": false,
      "foreign_position_since": null,
      "unknown_rounds": []
    }
  ]
}
```

Check the executor heartbeat after a keeper pass. The status command reads the
database, and the heartbeat reports the outcome of the latest venue check. Check
`loss_scopes[].unknown_rounds` for finished round IDs with missing P&L,
including rounds recorded by an earlier image. Run the keeper for at least one
pass on schema 0098 before using `reset-loss --accept-round`. It records those
rounds even with the switch off. If the keeper has no recorded
open loss for one of those rounds, it blocks openings. Reconcile the missing
fills or, after checking the venue history, use
`snapper futures-keeper reset-loss --wallet WALLET_ID --mode MODE --operator NAME --accept-round ROUND_ID --reason "Reviewed missing P&L"`.
Repeat `--accept-round` for each round you accept. Include
`--expected-trip TRIPPED_AT` from status when a trip is active.

The latest loss episode still binds the wallet and mode to its Kraken
account and environment after a reset. Replacing that account or environment
under the same wallet leaves openings blocked and pages the owner.
`reset-loss` clears an active trip or accepts named missing rounds. Rebinding
that loss history to a different account requires a separate operation that
this release does not provide.

Use a new Snapper wallet when moving to another Kraken account or switching
between demo and production. Keep the existing wallet with its keeper journal.

Before rolling back to the image that predates migration 0098, set
`futures_keeper_switch` to `off` and compare the keeper's recorded positions
with the positions on Kraken. The previous image can run on schema 0098 while
the loss evidence remains intact.

The reasons name no amount, because a heartbeat isn't private. The fills of the
loop's own orders send no "filled an unknown order" alert.

## Persistent process control across containers

The read-side process catalog routes (`GET /api/processes/available`,
`/configured`, `/schema/<name>`, and `/runs`) require effective
`READ_PROCESSES`; `GET /api/processes/summary` requires effective
`READ_SYSTEM_STATUS`. The current `viewer` named set contains both read
permissions, so a viewer can inspect the same process surface as an operator
but has none of the lifecycle permissions described below.

`POST /api/processes/<name>/start` and `/stop` are LOCAL runtime
operations on the node that receives them, so in the split topology
(feed in `snapper-feed`, strategies in `snapper-strategies`, executors
under their coordinator) they cannot control a process owned by a
different container. For STRATEGY targets, local start requires effective
`START_STRATEGIES` and local stop requires effective `STOP_STRATEGIES`; both
operations require effective `MANAGE_PROCESSES` for non-strategy targets. The
persistent, cross-container-safe control is
`PATCH /api/processes/<name>/desired-state`. Non-strategy targets require
effective `MANAGE_PROCESSES`; a STRATEGY `enable` requires effective
`START_STRATEGIES`, `disable` requires effective `STOP_STRATEGIES`, and
`restart` requires both. These mutation routes also require CSRF on the
cookie-authenticated path; `Authorization: Bearer` requests bypass CSRF per the
project-wide auth contract. The desired-state endpoint mutates only the DB state
(`enabled` / `restart_nonce`) of the `process_<name>` config — the source of
truth — and never starts or stops anything locally; the owning coordinator's
reconcile loop converges the running state. A `restart` requires the process
to be enabled (409 otherwise) and a client-minted `restart_nonce`
(`^[A-Za-z0-9_-]+$`, 8-64 chars, 422 if missing; idempotent — resending the
same nonce does not double-bounce). A per-wallet executor instance (404) and a
bare executor template (422) have no desired-state row; enabling a STRATEGY
re-runs the operator/wallet/grant scope check before the write. Enable and
restart return 409 if a live strategy lacks `parameters.max_order_base_qty`
or overlaps another enabled live strategy on the same wallet, exchange, and
instrument. You can still disable a legacy strategy that lacks a cap.

`POST /api/processes` uses the same target-aware model when it creates a
configuration. A STRATEGY target requires effective `CONFIGURE_STRATEGIES` and,
when created enabled, effective `START_STRATEGIES`; a non-strategy target
requires effective `MANAGE_PROCESSES`.

### Editing a strategy's scope or live order cap

`PATCH /api/processes/<name>/config` retargets an existing STRATEGY
config's operator, wallet, or AI-reviewer reference identities, and accepts
`max_order_base_qty` in the request payload. Supply a positive, finite JSON
number in base-asset units to set `parameters.max_order_base_qty`.
The route returns 409 if a live config still lacks a cap after the edit or
if an enabled live strategy would overlap another enabled strategy on the
same wallet, exchange, and instrument. It requires effective
`CONFIGURE_STRATEGIES`; cookie-authenticated requests also require CSRF. The
route fully enforces the caller's authorization at edit time via
`_enforce_strategy_scope` (operator membership, wallet grant, output coverage
→ 403/400). A non-strategy target → 400, an
executor instance / unknown name → 404, a bare executor template → 422,
and an undeclared reference-identity key → 400. `operator_public_id` /
`wallet_public_id` may be a concrete public_id or a `label:<name>`
reference: a label is resolved at edit time scope-qualified to the
caller's own operator memberships (so it can never resolve outside the
caller's authority), and an in-scope unambiguous label is accepted while
a blank/unresolved/ambiguous label → 400 and a concrete foreign operator
→ 403. Snapper stores the reference verbatim and resolves live strategy scope
at start and signal admission. The response always carries
`restart_required: true`. Apply scope changes to the running process with a desired-state
`restart` or a `snapper-strategies` restart under the flat-restart procedure
above. A cap change applies on the next live signal without a restart.

## Enable the feed

```
# 1. Populate Symbol + SymbolExchangeCapability rows from iapi.
#    (kraken_equities entry must be present for is_tradeable
#    cache hits; default deny on missing row.)
snapper update-kraken-equities-symbols --force

# 2. Verify the rows landed. SCD2 active rows have known_to set to the
#    canonical sentinel (9999-12-31 23:59:59.000000 on SQLite — see
#    _KNOWN_TO_ACTIVE_SQLITE in src/snapper/data/models.py).
sqlite3 data/snapper.db \
  "SELECT COUNT(*) FROM symbol_exchange_capabilities
   WHERE exchange='kraken_equities'
         AND known_to='9999-12-31 23:59:59.000000';"
# expect >= 38 (indices only; full catalog up to ~180 contracts)

# 3. Trigger an immediate runtime launch of the symbol-updater +
#    feed-publisher processes. `POST /api/processes/<name>/start`
#    invokes `ProcessLauncherService.start_process_by_name`, which
#    reads the existing persisted Setting row and applies the
#    request payload as RUNTIME-ONLY overrides — it does NOT
#    persist a new config row, and it does NOT go through
#    `ProcessRegistrySyncer`. (Persistent enable/autostart state
#    lives on the create / configure path: `POST /api/processes` or
#    the Settings page; the launcher reads that persisted state at
#    startup, while the registry syncer only seeds and updates the
#    DB rows from the code registry.) With
#    SNAPPER_COORDINATOR_INSTANCE_COUNT >= 2 only coordinator
#    instance 0 runs the startup registry sync; other instances log
#    "Skipping process registry sync on coordinator instance
#    <id>/<count>; instance 0 owns it" so replicas never race the
#    same temporal Setting rows.
#    The body is the full request envelope: `json_body` calls
#    `ProcessStartRequest.model_validate_json` on the raw body, and the
#    envelope (StrictDataSchema, extra="forbid") REQUIRES session_id,
#    sequence_id, public_id, and timestamp. A bare `{"payload":{}}` is
#    rejected with HTTP 422 before the handler runs. `payload` may carry
#    optional `mode` / `parameters` runtime overrides.
curl -X POST http://localhost:8000/api/processes/kraken_equities_symbol_updater/start \
     -H "Authorization: Bearer <token>" \
     -H "X-CSRF-Token: <csrf>" \
     -H "Content-Type: application/json" \
     -d '{"type":"process_start_request","session_id":"<sid>","sequence_id":1,"public_id":"<uuid7>","timestamp":"2026-06-07T00:00:00Z","payload":{}}'

curl -X POST http://localhost:8000/api/processes/kraken_equities_feed_publisher/start \
     -H "Authorization: Bearer <token>" \
     -H "X-CSRF-Token: <csrf>" \
     -H "Content-Type: application/json" \
     -d '{"type":"process_start_request","session_id":"<sid>","sequence_id":1,"public_id":"<uuid7>","timestamp":"2026-06-07T00:00:00Z","payload":{}}'

# To stop a running process later:
# curl -X POST http://localhost:8000/api/processes/<name>/stop ...

# 4. `/start` returns once the process is launched in the runtime;
#    there is no "wait one syncer interval" step on this path.
#    If you need the new state persisted across restarts, do that
#    via `POST /api/processes` (create / configure) rather than
#    via `/start`.
```

## Backfill historical candles

```
# 30-day 1-hour backfill of the configured KRAKEN_EQUITIES instruments.
# The default setting is the wildcard ["*"], which expands at runtime to
# the full mapped venue universe (all ~180 contracts).
snapper kraken-equities-backfill-candles -t 1h -d 30

# Or the Makefile wrapper (equivalent)
make backfill-kraken-equities-candles

# Single symbol, daily candles, 90 days
snapper kraken-equities-backfill-candles -s MNQU6-CME -t 1d -d 90 --no-resume
```

The endpoint is undocumented/internal — upstream application-layer
failures (HTTP 200 with `result=null` or non-empty `errors`) raise
`RuntimeError` so they are distinguishable from legitimately-empty
windows. See `src/snapper/infrastructure/exchanges/implementations/
kraken_equities.py:get_ohlcv` for the error contract. The command loads
the public egress pool before the first ticker-history request. An empty
symbol list returns before that load. Without a usable VPN the request
is refused and does not leave from the host address.

To seed daily history for the single-source read cutover and the DB-first
warmup, load cached Polygon grouped-daily rows as 1d candles. This loader is
cache-only — it reads the on-disk grouped-daily cache and never contacts the
Polygon API:

```
# Load every cached day strictly before the cut date as
# source='native', complete=True 1d candles under the live-read venue.
snapper polygon-load-grouped-candles --exchange kraken --cut-date 2026-01-01

# Or the Makefile wrapper (equivalent)
make run-polygon-grouped-candles EXCHANGE=kraken CUT_DATE=2026-01-01

# Single symbol; or --all for every Polygon-mapped native symbol.
snapper polygon-load-grouped-candles -e kraken --cut-date 2026-01-01 -s BTC-USD
```

`--exchange` is the **live-read venue** the persisted bars live under (e.g.
`kraken`) — never `polygon`; the loader writes the 1d history under the same
venue the read cutover and warmup resolve. `--cut-date` must sit at or before
the first UTC day live synthesis owns: the loader writes only days **strictly
before** it, keeping native backfill and synthesized live bars on disjoint day
ranges. There is **no** Docker variant of this loader (`make
docker-polygon-grouped` wraps the separate grouped-daily CSV download, not the
candle load). See [docs/cli.md](cli.md) for the full option reference
(`--symbol`/`-s`, `--all`, `--lookback-days`).

## Quarterly rotation

The default `KRAKEN_EQUITIES` instruments setting is the wildcard
`["*"]`, which expands at runtime to the full mapped venue universe,
so the default scope tracks every available contract automatically.
Rotation discipline applies when an operator narrows the setting to
an explicit allowlist: the chosen TradFi symbols are quarterly expiry
contracts (`MNQU6-CME` = Sep 26, etc.) and must be rotated before the
`InstrumentSpec.expiry_at` timestamp on any listed symbol drops below
14 days. Rotation cadence:

1. Pull the current expiry list. `native_symbol` lives on the
   `symbols` table (joined to `instruments` via
   `symbol_public_id`); expiry data lives on `instrument_specs`
   keyed by `instrument_public_id`:

   ```
   sqlite3 data/snapper.db \
     "SELECT sym.native_symbol, datetime(spec.expiry_at)
        FROM instruments AS i
        JOIN symbols AS sym
          ON sym.public_id = i.symbol_public_id
         AND sym.known_to = '9999-12-31 23:59:59.000000'
        JOIN instrument_specs AS spec
          ON spec.instrument_public_id = i.public_id
         AND spec.known_to = '9999-12-31 23:59:59.000000'
        WHERE i.exchange = 'kraken_equities'
              AND i.known_to = '9999-12-31 23:59:59.000000';"
   ```
2. Identify the next quarterly (e.g. `MNQZ6-CME` Dec 26 when
   `MNQU6-CME` Sep 26 drops below 14 days).
3. Add the new nearest contract by either changing the default
   `KRAKEN_EQUITIES` entry inside the `AppSettings.instruments`
   property default literal in `src/snapper/config/app.py` (code
   path — requires a deploy; roll back via git revert), OR overriding
   the `instruments` DB Setting row via the Settings page or
   `POST /api/settings/instruments/set` (immediate, no deploy;
   requires `CONFIGURE_SYSTEM` + CSRF). `instruments` is a
   read-only `@property`, so the DB Setting row is the only runtime
   override.

## Troubleshooting

- **Zero instruments after `update-kraken-equities-symbols --force`**:
  iapi reachability / Origin header mismatch, or no public VPN route.
  The application command loads the public egress pool and refuses with
  `AllRoutesQuarantinedError` when none is available; it does not fall
  back to the host address. The curl below is an operator probe of the
  upstream payload, not the application path. Run it from inside the
  compose network, so that it leaves through a public tunnel's SOCKS port
  (see [snapper-egress.md](snapper-egress.md)) and never from the host
  address. Verify
  `curl --socks5-hostname snapper-egress:1081 -H 'Origin: https://pro.kraken.com' -H 'Referer: https://pro.kraken.com/' \
   'https://iapi.kraken.com/api/internal/markets/all/futures-contracts?delayed=true' | head -c 200`
  returns JSON with `result.data[...]`, not `result:null,errors:[...]`.
- **WS disconnect loops on `ws-equities.kraken.com`**: inspect Kraken
  status page; no operator action required — the WS client backs
  off on reconnect. If the symbol_updater keeps returning zero
  rows across two consecutive runs, fire a monitoring alert.
- **Submit returns `422 instrument_market_data_only`**: expected.
  TradFi is observation-only. Point the strategy at a
  supported `can_trade=True` instrument such as ordinary crypto spot for execution.
  xStocks creation remains unavailable until its unit and accounting integration
  is complete; see [order execution support](order-execution.md).
- **Fragmented Kraken Equities 1m candles** (a settled minute holding
  more than one historical candle version, written from partial trade
  sets): the live-synthesis builder fix (`065463de`, live since
  2026-06-10) stops new fragmentation, and the historical damage window
  (2026-05-24 → 2026-06-10) was repaired in full on 2026-06-11
  (158 444 candles rebuilt from raw trades, rerun-idempotent). The
  one-off repair tooling was removed after execution; if fragmentation
  ever reappears, recover the `repair-equity-candle-fragmentation` CLI
  and its service/repository code from commit `50c98684`
  (`ix_trades_executed_at` from migration 0007 is still in place).

## Kraken Spot trade recovery evidence

Use the offline planner to compare a verified Kraken public Trades evidence
CSV with a trade snapshot from an isolated copy of the database. Supply the
capture's SHA-256 and its original half-open UTC window. The evidence format
retains the venue ID, instrument UUID, raw execution epoch and payload. The
planner canonicalizes the venue execution time to the same UTC millisecond
used by the live adapter.

Export the candidate instruments and trade IDs from the isolated database
copy, including any matching IDs with timestamps outside the capture window
so that timestamp conflicts are visible. Include this CSV header in order:

```text
instrument_public_id,trade_id,executed_at,price,size,side
```

For PostgreSQL, prepare `candidate-trade-ids.csv` from the two identity
columns in the evidence, with header `instrument_public_id,trade_id`.
On the isolated copy, run the following in one `psql` session:

```sql
SET DateStyle TO ISO, YMD;
SET TIME ZONE 'UTC';
SET extra_float_digits TO 3;
CREATE TEMP TABLE candidate_trades (instrument_public_id uuid, trade_id text);
\copy candidate_trades FROM 'candidate-trade-ids.csv' WITH (FORMAT csv, HEADER true)
\copy (SELECT t.instrument_public_id, t.trade_id, t.executed_at, t.price, t.size, t.side FROM trades AS t JOIN (SELECT DISTINCT instrument_public_id, trade_id FROM candidate_trades) AS c USING (instrument_public_id, trade_id)) TO 'trade-snapshot.csv' WITH (FORMAT csv, HEADER true)
```

The UTC export preserves the stored execution precision and includes all
stored matches for each candidate ID. Confirm the snapshot describes the
intended database and includes all candidate identities before using the
reported absence as evidence. The comparison reports duplicates and
discrepancies as errors.

Both CSVs must resolve to regular files inside `--input-root`, which defaults
to the current working directory. Relative CSV paths are resolved from that
root.

```bash
snapper plan-kraken-spot-trade-recovery \
  --input-root . \
  --evidence missing-trades.csv \
  --evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
  --stored-trades trade-snapshot.csv \
  --start 2026-01-01T00:00:00Z --end 2026-01-01T00:07:00Z
```

To use the labelled image configured for the `snapper` API service, set
`TRADE_EVIDENCE_DIR` to the absolute host path holding both CSVs. Mount that
directory read-only and pass its container path as `--input-root`. Compose
passes the command to the image's `snapper` entrypoint.
`SNAPPER_LOG_FILE` points the startup log at a container-local file, because
the shared `./data` log directory belongs to the service user. Like every
`snapper` command, these commands initialize the service's encryption
settings at startup, so run them with the service's environment.

```bash
docker compose run --rm --no-deps --pull never -T \
  --user "$(id -u):$(id -g)" -e SNAPPER_LOG_FILE=/tmp/kraken-spot-trade-recovery.log \
  -v "$TRADE_EVIDENCE_DIR:/recovery:ro" \
  snapper plan-kraken-spot-trade-recovery \
  --input-root /recovery \
  --evidence missing-trades.csv \
  --evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
  --stored-trades trade-snapshot.csv \
  --start 2026-01-01T00:00:00Z --end 2026-01-01T00:07:00Z
```

The JSON output counts exact matches and lists the candidate IDs still absent
from the supplied snapshot. The input represents an already investigated
missing set. Assess full venue coverage separately. The planner reads two
local files and leaves any historical insert or candle repair to a separate
operation.

### Import verified Kraken Spot trades

Use the importer with the investigated evidence and the original half-open UTC
window. The evidence CSV must resolve to a regular file under `--input-root`,
which defaults to the current directory. The importer validates the evidence
SHA-256 and requires millisecond-aligned UTC bounds. It treats `BTC/USD` and
`BTC-USD` as the same native symbol. Both modes verify the symbol and
instrument UUID against active Kraken Spot listings in the database configured
by `DB_URL`. A catalog mismatch causes a refusal before trade planning. The
importer makes no Kraken API calls. Run `snapper import-kraken-spot-trades`
locally with the same options, using the host input path for `--input-root`.
The examples below use the API service's image and database configuration.

1. Preview the import plan against the intended database. Mount the evidence
    directory read-only and pass `/recovery` as `--input-root`.

        docker compose run --rm --no-deps --pull never -T \
          --user "$(id -u):$(id -g)" -e SNAPPER_LOG_FILE=/tmp/kraken-spot-trade-recovery.log \
          -v "$TRADE_EVIDENCE_DIR:/recovery:ro" \
          snapper import-kraken-spot-trades \
          --input-root /recovery \
          --evidence missing-trades.csv \
          --evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
          --start 2026-01-01T00:00:00Z --end 2026-01-01T00:07:00Z

    The default run is read-only. It checks each candidate's instrument UUID
    and trade ID against the configured database. Duplicate or conflicting
    stored trades cause a refusal. Review the JSON counts in
    `missing_by_symbol` and `total_missing` and save `plan_digest`, which
    binds the sorted missing rows to the window and evidence SHA-256.

2. Supply the reviewed digest and a new receipt path to apply the plan. Use
    a writable input root containing a copy of the evidence. The receipt
    must be a new file in an existing directory inside `--input-root` and
    can be specified relative to that root. A read-only mount causes receipt
    reservation to fail with `EROFS` before any trade write.

        TRADE_IMPORT_DIR="$(mktemp -d)"
        cp "$TRADE_EVIDENCE_DIR/missing-trades.csv" "$TRADE_IMPORT_DIR/"
        docker compose run --rm --no-deps --pull never -T \
          --user "$(id -u):$(id -g)" -e SNAPPER_LOG_FILE=/tmp/kraken-spot-trade-recovery.log \
          -v "$TRADE_IMPORT_DIR:/recovery:rw" \
          snapper import-kraken-spot-trades \
          --input-root /recovery \
          --evidence missing-trades.csv \
          --evidence-sha256 "$TRADE_EVIDENCE_SHA256" \
          --start 2026-01-01T00:00:00Z --end 2026-01-01T00:07:00Z \
          --apply --expect-digest "$PLAN_DIGEST" --receipt import-receipt.json

    Apply recomputes the live plan and exits with status 2 if the digest
    differs. Each transaction handles up to 500 trades and enqueues historical
    trade-integrity work only for rows it inserts. Existing trades stay intact,
    and a matching trade the live feed stores concurrently is counted as
    already present. PostgreSQL takes no explicit table lock and uses a
    two-second lock timeout and a 15-second statement timeout. The command
    reads back each chunk and then verifies that the live plan has zero
    missing trades after apply.

3. Retain `$TRADE_IMPORT_DIR/import-receipt.json` with the evidence and dry-run
    output.

    The receipt records the window, evidence SHA-256, approved plan digest,
    committed chunk counts, totals, UTC timestamps, and the final
    `verified_missing` count. A null count means verification did not
    finish. An interrupted process can leave an incomplete receipt and
    committed chunks. Run a fresh dry run to review the remaining rows and
    use its digest with a new receipt path. After a complete import, a fresh
    dry run reports zero missing and an apply with that digest inserts zero rows.

The importer leaves existing trades untouched. Full venue coverage assessment
and candle regeneration remain separate operations.

## Portfolio P&L minimum-activation report

When a known Futures keeper fill is missing from live wallet P&L,
`get_wallet_overview` reports `futures_keeper_accounting_missing` and withholds
the wallet-wide net total. The recorded components and observed Spot equity
remain available. The optional `futures_keeper_closed_trading` result covers
closed Futures rounds with fully proven native fill times, prices and sizes.
It reports the USD price result and fees before funding and identifies fees
that are estimated. The chart continues to show the ordinary execution ledger
until it includes the keeper journal (#1448).

`snapper pnl-minimum-gate report` (and `check` / `inspect`) reads current
`PNL_SAMPLE_CALC_VERSION` sample rows without `require_reconciled`. After a
sample-version bump, the minimum-activation report counts as evidence only once
the new version's correction frontier has passed the entire report window.

## Live caps and closing orders

The per-order EUR cap and strategy `max_order_base_qty` apply by default.
The [wallet exposure rules](configuration.md#live-trading-interlock-kill-switch) already
allow a Kraken exit fully covered by venue inventory to pass the wallet cap.
To allow a proven reduction to exceed a cap that would otherwise refuse it,
an administrator with `configure:system` can set
`live_cap_reduction_exemption_enabled` to `"true"` through
`POST /api/settings/live_cap_reduction_exemption_enabled/set`. Set it back
to `"false"` to restore the default. Missing, invalid and unreadable values
keep the caps in force. Each setting change records the administrator and the
previous and new values in a `live-cap-reduction-exemption-set` audit row.

The opt-in covers proven sells and reduce-only buys that close an existing
short. For example, a bracket or trailing stop can buy back a short that
has grown beyond the default EUR 25 order or EUR 100 wallet cap. A spot
buy that adds exposure never qualifies.

To qualify at admission and again at the send claim, the entire order
must fit the current position after booking base-asset fees and accounting
for other orders on the same side. An oversized order keeps the cap on its
full quantity. Missing, stale or slow evidence never lets an order through.
While the opt-in is on or cannot be read, a possible reduction without a
complete proof is refused with `live_cap_reduction_unproven`, and system
reductions retry it. This code never counts as evidence of a stop. With the opt-in off,
the cap's own refusal is final, except for the close of a live stop (see below). The
[reduction proof](#orders-while-the-latch-is-set) applies even when the latch
is released.

A stop or trailing stop that a person or a delegate created also counts
against that user's own limits when it fires: `max_order_quantity_per_instrument`,
`max_open_orders` and `max_daily_notional_usd`. With the opt-in on, its close may
exceed them, too, but only with the same proof. An order that the user or delegate
places directly always keeps their limits. Two consequences of the opt-in:

- A delegate can create a stop that fires at once. So a delegate can close a whole
    position, whatever their limits say. They can't add exposure that way.
- If the USD price is missing, the exempted close is stored without a value. With a
    daily limit, that user's later orders are then refused for 24 hours with
    `prior_notional_unpriced`, also a close by hand. Remove the daily limit for that
    time if they have to trade.

Without the opt-in or the proof, the plan of a live stop stays armed. It tries again
after at most 30 seconds, for as long as new prices arrive and they are beyond the
stop. The EUR cap per order and the wallet exposure cap keep a live stop armed in the
same way. The wallet's owners get a safety-critical alert ("Stop waiting") at the
first refusal, and about every 16 minutes while the refusals go on. Each plan alerts
on its own. The alert names the reason:

| Reason | What it means for a stop | What helps |
|---|---|---|
| `max_order_quantity_per_instrument`, `max_open_orders`, `max_daily_notional_usd` | A limit of the user who created the stop | Raise the limit |
| `price_unavailable`, `prior_notional_unpriced` | That user's daily limit can't be checked without a USD price | A current price, or no daily limit |
| `live_caps_row_required` | That user has no limits at all, which live orders need | Set the limits |
| `live_order_notional_cap_exceeded` | The close is worth more than the EUR cap per order. The code is the same when there is no current price or no lot size, or when the quantity is less than one lot | Raise the cap. Less than one lot never passes, so cancel such a stop |
| `live_wallet_exposure_cap_exceeded` | The wallet's position doesn't cover the whole close, for example after a sale by hand or because another exit claims it | Check the position, then set a new stop for what is left |
| `live_cap_reduction_unproven` | The opt-in is on, but nothing proves yet that the close only reduces | Usually the next account reading |

If the price stays beyond the stop for a minute, users with `read:system_status` also
get an `exit_unsettled` alert, repeated every 15 minutes. The same alert follows when
the database can't be read at the moment a stop fires, or when a fired stop needs a new
order. An unreadable position is not a closed one, so the plan tries again.

Any other final refusal ends the plan of a live stop as `failed`, for example when
the market can't be routed any more, when the venue took a capability away or when the
close can't be stored. Without a halt or loss stop active, a close that is larger than
the position hits `live_wallet_exposure_cap_exceeded` during admission and keeps the
stop waiting (as listed above); an uncontested oversized close fails for good with
`live_wallet_exit_not_covered` at the send claim. Nothing closes the position then, so
the wallet's owners get a safety-critical alert at once ("Stop ended"), one for each
plan. Check the position, then set a new stop or close it by hand.

The plan of a paper stop ends as `failed` in all these cases and nobody is alerted.

Each exemption adds a `live-cap-exemption` control audit row with reason
code `live_cap_exempt_reduction` and the cap it passed. Kraken cash sells and
reduce-only orders still require full coverage from a fresh venue snapshot
at the send claim. For a fully covered limit sell, the exemption allows the
reservation to use an aged mark with the usual buffer. New exposure still
requires fresh marks for all pending orders. FX must always be fresh.

## Live Kraken Spot financing conflicts

Kraken Spot keeps spot cash holdings and margin positions in separate venue
inventories while Snapper nets one live `(wallet, instrument)` shard. Live
order admission enforces financing isolation under the wallet fence both when
the command is reserved and again at the send claim right before Kraken is
called, refusing conflicts with reason code `live_spot_financing_conflict`:

- A leveraged order is refused while the shard holds an open cash pool.
- A cash order is refused while the shard holds an open margin pool.
- A remainder of one Kraken step (`1e-8` base units) with proven financing does
    not block the other financing. The next fill ends the old cycle and starts a
    new one from flat. Two steps or more still block it.
- Opening or flipping orders are refused on a flat or open shard when an
    opposite-financing order is already open on the same pair (including
    unreserved venue orders). A clean flat shard with no open orders accepts
    both cash and leveraged orders.
- Pure reductions of a proven, matching-financing pool — a cash sell within
    the proven cash long, or a `reduce_only` leveraged order within the proven
    margin position after already-claimed exits — remain admitted even when an
    unrelated opposite-financing order is open on the pair.
- **Unknown or conflicting pool financing:** when the shard's open pool
    financing is `unknown` or conflicting (for example missing or contradictory
    order/command fill witnesses, mixed cash and margin fills, or a projection
    that disagrees with durable fills), Snapper refuses **every** order on that
    shard with `live_spot_financing_conflict`, including exits, because Snapper
    cannot safely book the resulting fill either.

### Operator recovery when `live_spot_financing_conflict` refuses an exit

1. Do not retry or force additional Snapper orders on the affected shard while
    its pool financing is `unknown` or conflicting.
2. Cancel any unwanted open orders on the pair first. Cancels are never
    blocked by `live_spot_financing_conflict`.
3. Inspect the live Kraken account directly (spot balances, open margin
    positions, and recent executions) and close or flatten the open position
    directly on Kraken if immediate risk reduction is required.
4. Reconcile the shard's durable fill/order provenance and projections against
    Kraken's trade history (see [Kraken Spot trade recovery evidence](#kraken-spot-trade-recovery-evidence))
    so the shard converges back to a clean flat or uniquely financed state
    before resuming Snapper orders on that pair.

## Automatic live loss halt

Treat this as a cumulative loss budget for a dedicated Kraken account.
A 50 EUR loss on a 100 EUR anchor reaches the default limit. A recovery in
market value can reduce the measured loss. Restarting and rotating a key on
the same account preserve the anchor. Releasing the halt preserves each
anchor whose wallet still guards the account.

Use one live wallet per Kraken account. If wallet reconciliation assigns the
account to another wallet, or another wallet holds an open loss anchor for
it, the executor logs an error and discards the duplicate wallet's
observations and funding. Resolve the duplicate configuration and verify
that the wallet holding the budget produces fresh samples before enabling
live trading.

### Before first use

1. Migrate through 0085 after 0083. Keep `live_trading_mode` halted. The
    credentialed executor needs account identity, balance, trade balance and
    ledger reads in addition to the wallet's existing order and position reads.
2. Inspect `GET /api/live-loss/status` or `snapper live-loss status`. Check the
    wallet and account IDs, holdings, marks, both EUR valuations and ledger
    activity against independent account records. Resolve unexpected balances
    or transfers before sealing. Verify margin currency, ledger lag, withdrawal
    reversals and private request limits on the intended account before use.
    Real-account validation is still required for balance and ledger precision.
    Check running balances and fees across partial fills, buys and sales above
    5 EUR, especially when a transfer and a fill share a timestamp.
3. With no working orders, unresolved sends or pending confirmations, seal a
    valid reading at most 60 seconds old covered by a complete ledger read.
    The wallet snapshot must be fresh and agree on the account. A send or
    newly detected funding since the reading requires new evidence. Before
    sealing or re-anchoring, independently check Kraken for pending withdrawals.
    Balance already deducts them, and a later cancellation could mask a loss.
    The ledger has no reliable clearance signal. Set the JSON boolean
    `confirm_no_pending_withdrawals` to `true` or pass the CLI flag
    `--confirm-no-pending-withdrawals` only after that check. Both actions
    refuse a visible pending withdrawal. The newest attempt must identify the
    account and have a valid reading with complete ledger coverage. After a
    failed attempt, wait for a new one. Re-anchoring requires a different
    sample from the one that started the current budget.
4. Save the returned anchor ID for review. A second seal for the same Kraken
    account is refused. A new Kraken account requires its own seal. A surviving
    `enabled` setting alone cannot authorize an exposure increase.

### What the stop measures

The supervised executor samples about every 20 seconds, even while halted.
It brackets `TradeBalance(asset=ZEUR)` with two balance reads, retrying a
split reading once. It compares `eb + n` with balances at local EUR marks
plus the same unrealized margin result `n`. Cash held for orders counts once.
Realized fills, fees and rollover affect balances. The lower reading wins.
A difference above 3 EUR invalidates the sample. Stale marks are allowed
only below 0.50 EUR combined. An unmarked positive balance contributes zero
locally and must still fit the 3 EUR comparison.

A sample with stale marks, conflicting readings, stale ledger evidence or
an unexplained inflow cannot refresh visibility or authorize a new budget.
It can still prove a loss. If these checks fail but both valuations are fresh,
subtract pending inflows from the higher equity, then subtract that result
from the anchor. With a 100 EUR anchor and no funding, 40 and 50 EUR prove
at least 50 EUR of loss. If local marks are known to be stale above the dust
allowance, only Kraken's valuation counts toward the two required breaches.
A split account read cannot prove a loss.

With fresh readings of 40 and 90 EUR, only one valuation breaches. The
executor immediately blocks new exposure and reset. It schedules a retake
four seconds from the first uncertain sample in each run. An invalid read
between disputes lets the next dispute get its own fast retake.
Proven reductions and cancels stay available.

The first valid breach, invalid sample showing a possible breach or
unvalued incoming payment starts a shared two-minute deadline. This includes
an invalid sample on which both readings breach. Only a valid sample below
the limit clears the deadline. If retakes fail after a valid breach, the
two minutes run from the start of that breach sample. A split or unreadable
account cannot postpone the halt.
The trader checks stored evidence every five seconds and latches at the
deadline even if the last valid sample showed no exposure. Repeated
attempts and restarts cannot extend it. The `live_halt_latched` alert
reports that no valid sample resolved the possible loss.

New exposure stays blocked until a valid sample clears the deadline, even
after the 60-second breach confirmation window expires or a funding
confirmation brings the last measured loss below the limit.

A first breach blocks new exposure and schedules a retake four seconds from
the start of the sample. If a pass takes longer, the next starts immediately
after commit. A second breach within 60 seconds commits the
[wallet-wide halt](#wallet-wide-live-halt) with that sample, even after an
intervening recovery. Sampling and confirmation use the executor's monotonic
clock. Across restarts only a nonnegative UTC interval can confirm a breach.
The existing sweep and `live_halt_latched` alert follow. Short dips can escape
detection. Private reads yield to orders between calls. An in-flight private
call can still delay an order. The executor checks its credential revision
under the halt writer lock and discards results from a superseded key.

### Funding and outages

The ledger reader normally runs every second sample, overlapping 30 minutes
and deduplicating by ledger ID. It follows Kraken's cursor even on a short
page. Only a valid terminal page advances coverage. The overlap starts from
the earlier of the last complete read and the last valid sample, even after a
long outage.
Gross increases above 5 EUR require matching ledger balances for the changed
assets. Trace every grown balance, including EUR sale proceeds, back to
the last valid sample. Each trade credit needs a matching debit on the
payment asset's running balance chain, even if a deposit left that asset
unchanged. Freshly priced quantities allow up to one cent of EUR rounding.
An increase with a missing or stale mark triggers an immediate ledger read,
even below the 5 EUR threshold. These quantities must match exactly.
A ledger position more than three minutes old invalidates a reading. Spot
balance proof excludes Kraken derivatives postings. Futures trades, periodic
funding and automatic collateral conversions are trading results. Transfers
and other unknown postings still require funding review.

Trace Kraken collateral conversions like trades. A Spot/Earn allocation,
return or staking migration counts as internal only when both legs share a
nonempty reference, move equal units of the same underlying asset and
reconcile back to the last valid sample in one complete ledger walk.
Both legs must follow that sample's balance read. The executor finds that
point in the ledger by its running balances: the latest posting time between
the sample's start and its commit, each widened by five seconds of clock
skew, at which every walked balance equals the sample. Clock skew therefore
neither admits an earlier debit nor drops a later move. A round trip back to
the same balances within those few seconds stays pending.
Keep seen debit IDs throughout the 30-minute ledger overlap, with allowance
for clock skew. A debit read by the reference sample's own ledger walk stays
ineligible because it may already be reflected in the reference balances.
A leg that shares its posting time with another entry inside the read
bounds also stays pending.
An incomplete walk cannot prove a move, so its Earn credits are stored as
pending. Each pass advances an unfinished walk or checks for evidence of
pending Earn moves, even when balances have returned to their prior values.
A complete walk reviews each credit against the valid sample recorded when
it was detected, never one older than the budget, and returns proven internal
credits to baseline. A legacy credit without a reference stays pending for
owner review. An apparent breach defers to the two-minute watch only when
allowing for the priced pending Earn credits would put the loss below the
limit. Otherwise it counts toward the normal two-sample latch. Unpriced
Earn credits provide zero cover. A complete walk can lack the evidence
needed to prove a pair, so walk completeness alone does not decide the latch.
Keep each `.F`, `.S`, `.M` and bonded `.B` balance separate and use its
underlying asset's price. A suffix alone never exempts a transfer.
Check the [Kraken ledger fields](https://support.kraken.com/articles/360001169383-how-to-interpret-ledger-history-fields)
when distinguishing an internal move from a reward or airdrop.

If a valid sample falls between the legs or the debit has left the overlap,
the credit becomes pending funding. The debit remains in the measured loss.
Check both postings and confirm the credit by ledger ID once a price is
available. Confirmation preserves the loss and the latch. If the transfer
caused a false breach, reconcile the account, wait for a fresh ledger-covered
sample and explicitly re-anchor while halted
before requesting a separate reset. Record the transfer references and the
reason for the new budget.

Deposits, withdrawals, most rewards, other transfers and unfamiliar types require
review. A trade or collateral conversion credit without a reference also
requires review because its payment cannot be traced. Other trades, fees,
margin, rollover and settled entries are trading results. New funding
alerts the owner and blocks increased exposure. Pending inflows are subtracted
and outflows receive no credit. The executor prices newly detected funding
even if the asset has already been sold. Stale marks cannot value funding
or authorize a withdrawal adjustment, even below the dust allowance.

Small Kraken Spot staking rewards can stay unconfirmed without blocking
orders. The native ledger must confirm the wallet, account and posting
details for every pending `staking` credit with an empty subtype. Each
currency credit must be positive and its fee must be nonnegative and
smaller than the credit. First acceptance needs fresh EUR marks.
The sum of the highest known gross values of accepted rewards must be at
most 0.50 EUR for the whole budget.
Snapper still subtracts the credits from equity, so fees remain losses.

The gate, watch, status review list and alerts apply this check to existing
entries too. The executor records accepted credits on valid samples.
During a restart or price gap the normal outage rules apply. Previously
accepted credits retain their allowance while native proof and stored
valuations still support it. Snapper considers proven credits oldest first.
A new credit without a receipt or above the remaining allowance needs
review on its own. Each entry keeps its original detection time. A
latched stop still requires an owner reset, and starting a new budget
still requires confirmation of all pending entries.

If a pending credit has never had a fresh price since detection, the
executor still subtracts every priced inflow. It applies
the usual valuation checks and uses zero for the unknown
credit only to test for a breach. For example, with a 100 EUR anchor,
60 EUR of equity and a known 20 EUR deposit, the loss is at least 60 EUR
even alongside an unpriced reward. Two supported breaches within 60 seconds
still latch. The sample stays invalid (`funding_unvalued`) and cannot
refresh visibility, permit a reset or start a budget.

Even apparently unchanged equity may include proceeds from selling an
unpriced deposit. Every such unvalued sample therefore counts toward the
two-minute deadline above, including the first breach. This can stop a
flat account over a small reward even if no money was lost. Check the
ledger and restore pricing where possible. A failed or split account read
or negative non-EUR balance preserves any existing deadline without
starting a new funding dispute.

Check settlement and cancellations before confirming funding. Review the
ledger ID, asset, units and direction of each deposit, withdrawal or transfer
you select. Snapper computes signed EUR adjustments from Kraken ledger units
and stored prices. For a non-EUR credit it retains the highest fresh valuation
since detection, even from an invalid sample. If a selected credit has no
usable price, it stays pending and the whole confirmation is refused.
Both `proposed_eur` and `minimum_eur` are null until a price is available.
Restore pricing and retry with the current anchor ID.

A withdrawal or transfer out can reduce the anchor only when it was posted
after the sealed sample's read window, including clock skew, and has a usable
valuation. An earlier or unpriced outflow can be confirmed with a zero
adjustment. Confirmation versions the anchor and preserves the original budget
start. Funding still pending after 15 minutes with possible exposure triggers
a stop and can trigger another after release.

The trader checks durable samples every five seconds, independently of the
executor. At two minutes without a valid sample, new exposure is blocked and
one outage alert is due. At 15 minutes, the trader latches if inventory above
dust, margin, a working order, a newer send claim or missing evidence means
exposure is possible. Claims for the current account count from five seconds
before the sample. An unresolved send counts regardless of age. Watch and
paging follow the active wallet and its latest identified account. A
demonstrably flat account with no disputed loss stays blocked without a new stop. Restore the
executor and reconcile the account before recovery.

Automatic and manual purges keep 30 days of samples, the latest identified
account per wallet, the latest valid sample per account, both readings behind
each loss latch, and every sample cited by an anchor version or outage. An
isolated breach can age out. All funding and anchor versions remain.
Outage steps belong to the budget, so a re-anchor on the outage's own sample
starts with none consumed. A host clock more than five seconds behind a stored
funding or anchor version fails closed: the sample is not stored and admin
actions answer 503. Live-loss admin actions (`seal`, `confirm-funding`,
`re-anchor`, and `reclassify-futures-results`) also pin the current Kraken
credential and refuse any sample or wallet snapshot requested at or before that
credential's timestamp plus five seconds of clock skew; after rotating or
restoring a key, restart the executor and wait for a new sample beyond that
window. Funding values use 50 digits, rounded towards a larger loss.
Downgrade locks the loss tables before checking and refuses even a closed
anchor. Do not remove history to force a downgrade.

### Confirming ledger funding

1. Read `GET /api/live-loss/status` or `snapper live-loss status`. Verify
    the wallet, account, anchor and pending ledger IDs against Kraken.
    `proposed_eur` shows the computed adjustment. For a credit awaiting a
    price it is null. Restore the price feed and wait for a fresh sample.
2. With the human owner permission `reset:live_halt`, send an authenticated
    `POST /api/live-loss/confirm-funding` with the usual CSRF token for a
    browser session. Supply the reviewed ledger IDs, each once.

    ```json
    {
      "wallet_public_id": "WALLET_UUID",
      "anchor_id": "ANCHOR_UUID",
      "ledger_ids": ["LEDGER_ID"],
      "reason": "Reviewed settled account funding in Kraken"
    }
    ```

    In the CLI, run `snapper live-loss confirm-funding` with `--wallet`,
    `--anchor-id`, `--operator`, `--reason` and one `--ledger-id` per entry.

3. Verify the new anchor and the `live-loss-funding` control audit. It records
    the owner, reason, ledger IDs, adjustments and both anchor versions. A
    refused confirmation, including an unknown or already confirmed ID,
    writes `live-loss-funding-refused`. CLI operator authorization refusals
    and REST funding authorization refusals with a validated request also
    write this audit. The budget start and latch state stay
    in effect.
    Wait for a new valid sample and reconcile the reported loss. Resolve any
    remaining disagreement between Kraken and local holdings first. If the loss
    reaches the limit, reset remains blocked. Only a separately approved
    re-anchor grants a new budget. Follow [Releasing the latch](#releasing-the-latch)
    for the separate owner reset. Live mode stays halted after reset.

### Correcting stored Futures results

Earlier versions could record derivatives results as pending external funding.
Read `snapper live-loss status` and match the wallet, Kraken account, current
anchor and each pending ID against the exchange ledger. An active
administrator can run `snapper live-loss reclassify-futures-results` with
`--wallet`, `--anchor-id`, `--operator`, `--reason` and one `--ledger-id` for
each reviewed posting. A fresh wallet snapshot from the current credential's
lifetime must identify the same account. The command keeps that credential
current through the correction and refuses a write if the host clock is
more than five seconds behind the anchor.

Before applying the correction, verify the exact selection on the target
database with a read-only check. Afterward, read the status and verify which
pending entries remain.

The command accepts `derivativesfuturestrade`, `derivativesfundingratechange`
and `derivativesflexconversion`. It moves eligible pending entries to baseline,
keeps their history, and records the operator, reason, anchor ID and affected
IDs in `live-loss-derivatives-results-reclassified`. It preserves the loss
anchor, budget and latch state. The whole selection is checked before any
entry changes. Repeating the same correction has no further effect.

## Wallet-wide live halt

One durable latch stops live trading on every wallet and venue. Three sources
can set it: `POST /api/live-halt/stop`, the CLI, and automatic triggers that
call `latch_live_halt`.

| Action | Permission | Roles |
| ------ | ---------- | ----- |
| `GET /api/live-halt/status` | `stop:live_trading` | `admin` |
| `POST /api/live-halt/stop` | `stop:live_trading` | `admin` |
| `POST /api/live-halt/reset` | `reset:live_halt` | `admin`, never an AI, delegate or service principal |

The web app offers both changes to an active administrator, on phones and
desktops. **Stop live trading** is always in the safety bar at the top.
**Release the stop** appears next to it while a stop is set.

Both `POST` routes take a JSON `reason`. Browser sessions use the normal CSRF
token. From the application host, run
`snapper stop-live-trading --operator NAME --reason REASON` against the
configured database.

### What a stop does

1. The latch and its audit row commit first. From then on live orders are
    refused unless they are proven to only reduce a position.
2. The sweep then requests a cancel for the live orders that were working or
    being sent, on every wallet and venue, except the
    [orders the stop keeps](#orders-the-stop-keeps). If the sweep fails, the
    latch stays.
3. The trader repeats the sweep every five seconds while the latch is set. It
    retries a refused cancel after 30 seconds. Repeating the stop retries at
    once. An exit doesn't wait for all these cancels, see
    [Order of waiting commands](order-execution.md#order-of-waiting-commands).
4. Each live executor compares the venue's open orders with the latch in every
    reconciliation cycle (60 seconds). It cancels an open order that no working
    Snapper command explains. **This includes orders placed by hand at the
    venue.** A cancel sent more than 90 seconds ago whose order is still open
    counts as failed and is retried. Walutomat cancels confirmed orders as
    pages arrive. A failed page leaves inventory incomplete and provides no
    evidence about missing orders.
5. Every owner of an active live wallet and every user with `reset:live_halt`
    gets a safety-critical `live_halt_latched` alert on the next notification scan.
    The first alert reports that cancels are pending and position details are
    unknown. The scanner sends at most one follow-up with all details per
    recipient and episode, including across restarts. It waits for final
    protective cancel outcomes and a successful post-stop inventory of open
    venue orders for every exposed wallet. After five minutes it reports
    available facts and what remains unknown, even if the venue is
    unreachable. A failed database read is no fact, so the scanner repeats it
    every five seconds. It sends one page about such a gap, with what it knows:
    after five minutes in a row without a complete read, or five minutes after
    the stop if a cancel has no final outcome. For a released stop it does so
    only if there is something to report. Recipients who already have all
    details don't get it. Once the reads work again, the follow-up with all
    details still comes. If they show nothing to report, no further page is
    sent. If the stop is released during a scan, the scanner drops what it has
    read and looks again. Wallet owners see their wallets. Reset permission
    holders see all available details.

A Kraken close can be placed as soon as the unclaimed position covers it.
When the wallet reserves a proven reduction under the latch, it records the
episode in the same transaction.
The sweep leaves that order alone for this episode only. The send claim
checks the proof again. An earlier order stays subject to the sweep even if
its host clock was fast. A later stop after reset covers
orders admitted during the previous episode.

For a missing acknowledgement, the sweep holds the cancel until the command,
the order projection, a venue event or the open-order scan identifies the
venue order. Check the wallet, venue, instrument and order identifiers if a
cancel stays pending. Conflicting evidence needs reconciliation. An inventory
scan cannot authorize a new venue-only cancel after its episode ends.

**The stop never closes a position, and it requests a cancel for every
protective order that it can't prove to only reduce one.**

The stop and status responses return `protection` with confirmed protective
cancels and the available live position projection by wallet, instrument, side
and quantity. A cancel request or refusal does not count as a cancellation.
An empty `open_positions` list means the live projection is flat.
`null` means the projection is unavailable. `protective_cancels_state`
distinguishes pending and unknown evidence
from known results. Refresh status for results recorded after the follow-up.
A detail read that fails or takes too long leaves its part unknown and never
undoes the stop. Each read has five seconds after a stop and one second in the
status. The log line `Live halt detail unavailable` names the read, says
whether it was still waiting for a database connection, and shows the time it
took.
A venue-confirmed cancellation of the order counts even when an earlier
cancel request failed. Open positions may be without venue protection until
you act.

**With an open position, use the stop first.** Keep live mode enabled while
closing the position. Set `live_trading_mode=halted` only once the wallet is
flat. It blocks every live submit, including sells. After a key rotation
restart the executor. If the old key was revoked, cancels cannot work until
the executor loads the new key.

When the stop cancels or refuses one leg of a paired trade, the other leg is
not flattened automatically, also not after a reset. The group moves to
`manual_intervention`. A leg refused by the loss limit counts the same way,
even when the refusal came before the latch was set.

A compensation that lacks proof of the position, or fresh wallet evidence,
tries again at every scan for up to 20 minutes after the pair was broken and
the leg had ended. A closing order that fails at the executor or the venue
reopens the leg, and the next attempt counts against the same 20 minutes. A
restart does not extend them. An order whose outcome is unknown sends the leg
to an operator at once.

The wallet's owners get an alert when a live leg is still open after 60
seconds. They get another one when the group moves to `manual_intervention`,
for each live leg with an open quantity. From then on nothing closes these
legs until an operator does. If an alert still says that Snapper is trying, a
closing order may be in flight: check it at the venue before closing by hand.

### Orders the stop keeps

The sweep decides this for each order that was working before the stop, and
again every five seconds:

| Order | Decision |
| ----- | -------- |
| The venue enforces reduce-only for it and the order carries the flag | keep |
| Unlevered Kraken sell that fits into the position | keep |
| The position can't be read, or it is behind its fills | wait for at most two minutes, then cancel |
| Anything else, also every sell of the EUR settlement balance | cancel |

Competing Kraken sells of one asset are kept in a fixed order until the
position is used up: stop orders first, then take-profits, then the rest,
oldest first. The other open sells of that asset count against the position
too. Only the quantity that hasn't been filled counts.

**A decision to cancel is not a confirmed cancellation.** The sweep requests the
cancel, and the venue can answer later or refuse it.

Once the stop has decided to cancel an order, it never keeps it again. The
executor also compares a kept order with the venue. The decision changes to
cancel if the side differs, the quantity is larger, or the reduce-only flag is
missing on a product where the venue enforces it.

The follow-up alert lists the kept orders, or calls them unknown if they
couldn't be read. If the decision changes from keep to cancel, the owners of
that wallet and users with `reset:live_halt` get a separate alert. Confirm the
outcome at the venue before replacing protection. The decisions are stored as
`live-halt-order-decision` control records.

### Orders while the latch is set

Only Kraken spot checks the stop in the transaction that claims a send.
Walutomat and Kraken Futures refuse live submits, including probes, even
with the latch released. Cancels and paper trading remain available.

A Kraken spot order passes a set latch only when durable evidence proves all of the following:

- it trades the product that holds the position: an unlevered sell against
    owned inventory other than the wallet's EUR settlement balance, or a
    `reduce_only` order against a margin position
- its quantity, plus every other active claim on that side for the same
    base asset, fits inside the position
- the position already contains every stored fill for that pair

An active sibling claims its full sent quantity across all pairs of the base
asset. A BTC-USD sell can therefore hold back a BTC-EUR sell. Partial fills,
terminal reports and reported cumulative quantities leave the claim in place.
For example, with 1.0 BTC held and a sibling sale of 0.6 BTC, up to 0.4 BTC
remains available to another sale. An exit of 0.9 BTC waits and can retry as
`live_halt_reduction_unproven` when settlement releases the claim.

The claim ends when wallet reconciliation closes the reservation. That
requires two complete account snapshots, at least ten seconds apart, that agree
after the settlement delay and durable fills that account for Kraken's reported
execution. Terminal
quantities, including an explicit zero, must agree on the market's quantity
step. A contradiction keeps the full claim or restores it if the reservation
already closed. The next notification scan sends a
safety-critical `live_halt_latched` alert at ERROR severity to the order's
wallet owners and users with `reset:live_halt`. Each recipient sees one
contradiction alert per order per episode.

Trading mode still applies, and so do the caps as described under
[Live caps and closing orders](#live-caps-and-closing-orders).

| Reason code | Meaning | System reductions |
| ----------- | ------- | ----------------- |
| `live_halt_unfenced_venue` | The venue cannot check the latch while claiming the send | refused |
| `live_halt_latched` | The order does not only reduce a position | refused |
| `live_halt_reduction_unproven` | It may reduce, but the evidence is missing or late, or an unsettled sibling still claims what the wallet holds | retried |
| `live_halt_state_unavailable` | The latch is missing or unreadable | retried |

If a leg of a paired group ends refused with one of these codes, the group is
never flattened automatically, not even after a reset. That includes
`live_halt_state_unavailable`: nobody could tell whether a stop was set at that
moment, so a person decides.

An empty latch table reads as unavailable, never as released. Migration 0083
seeds a release only when creating the table. Replaying the migration
preserves a missing current row. A stop repairs it into a latched episode.
Downgrade requires exactly one current row in the released state.

The same migration adds a partial index over the current live create and
submit commands, by wallet, market, side and id, so the sibling scan never
reads closed revisions, paper orders or other wallets, and a partial lookup
index on `control`. On PostgreSQL both are built `CONCURRENTLY` after the
latch table change commits, with a 5 second lock timeout and a 15 minute
statement timeout. An interrupted concurrent build can leave an INVALID index.
Rerunning the upgrade drops such an index concurrently and builds it again,
and the upgrade fails unless both indexes are valid afterwards. The check finds
each index through its table, in that table's schema, and requires it to be
valid, ready and live. An index of the same name in another schema on the
search path is never probed or dropped.

Downgrade first checks the release without a lock, then drops both indexes the
same way, and only then locks the latch table, waiting at most 5 seconds,
checks again and drops it. A timed out index drop leaves the latch and the revision in place, so the
downgrade can simply be rerun. If a stop is set between the two checks, the
downgrade is refused with the latch intact and only the two indexes gone.

### Exits waiting for settlement

Outside a halt the same wait is reported as `live_wallet_exit_contested`.
It does not count as evidence of a stop. The send claim raises it, so the
order is stored already and the executor holds it for its dispatch TTL. What
follows when the TTL ends depends on the order:

- A bracket or trailing stop gets a fresh child.
- A paired compensation reopens its leg, and a later scan stores a new order.
- A one-shot exit goes back to the poll, which stores a new order until the exit
    deadline. This happens once Snapper has recorded the end of the refused order, up to
    a minute after the refusal. After the deadline the round trip is an incident and the
    position stays open.
- Any other closing order fails.

An exit whose account can't be read at the send claim
(`live_wallet_exposure_unverifiable`) waits and ends the same way. An entry, or a cash
sell of euros, gets only one attempt, and the executor rejects it as never sent a few
minutes later. The send claim checks the dispatch TTL again once it has read the
account, so an order that got too old meanwhile is refused with the same code.

1. Check the order and remaining position at Kraken. A sibling can hold back
    a larger exit even after Kraken reports it terminal. A smaller exit can
    proceed if the remaining quantity covers it.
2. If the reported execution and durable fills agree, allow wallet
    reconciliation to confirm the order. The observed wait is 60–300 seconds
    under normal operation. It depends on when reconciliation sees the report,
    the configured settlement delay and when two complete snapshots agree.
    Failed reads, changing balances and several pending fills can extend it.
    The executor retries within the original dispatch TTL. If a fired bracket
    or trailing-stop child expires first, the plan can create a fresh child
    once the previous command is durably proven unplaced and the exit passes
    current admission. The plan retains the fired close across restarts. A
    child with a send claim or ambiguous venue evidence stays in reconciliation.
3. If contradictory or incomplete evidence keeps an urgent exit waiting, use
    the existing owner manual stop path. Keep the latch set, confirm the
    sibling orders and position at Kraken, and close the remaining position
    by hand there. The latch sweep can cancel resting venue orders, including
    orders placed by hand. Verify the fill and remaining position directly at
    Kraken.
4. Once the wallet is flat, follow [Releasing the latch](#releasing-the-latch).
    An unresolved order requires the documented
    `"override_unresolved": true`, which the reset audit records.

Use [`live-wallet-release`](cli.md#live-wallet-release) for the documented
operator release cases. The claim stays in place until two consecutive,
unused account snapshots taken after the operator close, at least ten seconds
apart, agree on the position at the account that sent the order. The explicit
old-account-unreachable override releases that account's claims. Contradictory
fills keep an ordinary release claimed and remain visible to the halt pager.

### Releasing the latch

In the web app, press **Release the stop** in the safety bar. The dialog shows
when the stop was set, who or what set it, its reason, the working orders with
their last cancel attempt, and the open live positions that Snapper knows.
Write a reason and confirm. When anything on the screen changes after that, the
dialog asks for a new confirmation. It sends the episode that was on the screen,
so all rules below apply, and it explains a refusal in words. It never changes
`live_trading_mode`. In time travel the button is hidden.

The dialog can't solve two refusals. Both need your own request, as described
below:

- **Orders are not settled.** Check them at the exchange, because the dialog
    doesn't list orders that only the exchange knows. If the server keeps
    refusing, step 3 below explains `override_unresolved`.
- **The wallet uses another Kraken account.** See `release_anchor_ids` below.

With your own request:

1. Read `GET /api/live-halt/status`. It lists the episode, the working orders
    and their last cancel attempt. `pending` means the venue has not confirmed
    yet. `failed` and `unrequested` need another sweep.
2. Confirm the wallet is flat and set `live_trading_mode` to `halted`.
3. Send `POST /api/live-halt/reset` with `reason` and the `episode_id` from
    status. The reset is refused with `live_halt_episode_mismatch` when another
    stop has happened since. Unresolved orders, including unconfirmed
    venue-only cancellations, cause `live_halt_unresolved_orders`. Review
    the orders at the venue. An administrator with reset permission can
    explicitly send `"override_unresolved": true`. The reset audit records
    the flag and the outstanding order identities.

For every stop, reset requires each current anchored account to have a valid
sample less than two minutes old with measurable loss below the limit.
A breach, possible breach or unvalued credit since the last valid sample below
the limit also refuses reset with `live_loss_limit_reached`, even after a
confirmation or a higher limit brings the measured loss below it. Wait for the
next valid sample. Otherwise the watch would latch again on the same deadline.
`override_unresolved` cannot bypass this check. Reset preserves current anchors
and leaves the mode halted. A reviewed `re-anchor` with a reason, the current
anchor ID and explicit confirmation starts a new budget for a current wallet.
It requires the same halted, settled state as sealing.

An anchor stays open when its wallet is deactivated or identified on a
different Kraken account. It blocks other wallets from starting a budget on
the original account until an active human administrator resets the halt.
Review the old account and record the reason in the reset. A successful reset
closes the budgets of deactivated wallets and keeps their history.

A wallet that is still live but whose newest sample names another account
keeps its budget, because one sample from a key that was replaced by mistake
must not end it. Status lists such a budget in `other_account_budgets`. The
reset is refused with `live_loss_budget_displaced` until the wallet samples its
original account again, or until the owner names the budget in
`"release_anchor_ids": ["ANCHOR_UUID"]`. Naming any other anchor is refused with
`live_loss_release_invalid`. The reset audit records the named IDs, and the
named budgets close like those of deactivated wallets. The `live-loss-orphan-closed`
audit records the prior anchor, its last measurable loss, and the ledger IDs
recorded as baseline. Baseline entries retain their IDs so the next ledger
walk cannot count them twice. Pending funding stays with the account if a
current anchor still guards it. After closure, the replacement wallet must
pass the normal fresh-sample, settlement and seal checks before it receives a
new budget. See the [loss commands](cli.md#live-loss).

Closing an old budget needs a latched halt. If the halt is already released,
the reset answers `live_halt_not_latched`, so stop live trading first and then
reset with the new episode.

If a live wallet and a deactivated wallet both still hold a budget on one
account, which supported steps don't produce, the executor discards the live
wallet's samples and every reset is refused as stale. Trading stays blocked.
Keep `live_trading_mode` halted and close the deactivated wallet's anchor
version in a reviewed database maintenance step, then wait for a fresh sample
of the live wallet before resetting.
