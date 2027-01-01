# Messaging (ZeroMQ)

Snapper uses ZeroMQ for inter-process communication in a pub/sub architecture.
The central component is an XPUB/XSUB broker that routes messages.

## Architecture

```mermaid
flowchart TB
    subgraph Publishers
        P1["Publisher<br/>Feed"]
        P2["Publisher<br/>Strategy"]
        P3["Publisher<br/>Trade Runtime"]
        P4["Publisher<br/>Executor"]
    end

    subgraph Broker["ZMQ Broker"]
        XSUB["XSUB Socket<br/>bind XSUB endpoint"]
        Proxy["Proxy Loop"]
        XPUB["XPUB Socket<br/>bind XPUB endpoint"]
        XSUB --> Proxy --> XPUB
    end

    subgraph Subscribers
        S1["Subscriber<br/>Strategy"]
        S2["Subscriber<br/>Trade Runtime"]
        S3["Subscriber<br/>Executor"]
        S4["Subscriber<br/>Bridge"]
        S5["Subscriber<br/>Logger"]
    end

    P1 -->|connect| XSUB
    P2 -->|connect| XSUB
    P3 -->|connect| XSUB
    P4 -->|connect| XSUB
    XPUB -->|connect| S1
    XPUB -->|connect| S2
    XPUB -->|connect| S3
    XPUB -->|connect| S4
    XPUB -->|connect| S5
```

## XPUB/XSUB Broker

The broker is the central message hub:

- **XSUB** — Publishers connect here.
- **XPUB** — Subscribers connect here.

The broker binds to `ZMQ_BROKER_BIND_XSUB` / `ZMQ_BROKER_BIND_XPUB` when those
bootstrap variables are set. When unset, the bind endpoints fall back to
`ZMQ_BROKER_XSUB` / `ZMQ_BROKER_XPUB`, whose local defaults are
`tcp://127.0.0.1:7500` and `tcp://127.0.0.1:7501`. Docker deployments set the
bind endpoints to routable container interfaces such as
`tcp://0.0.0.0:7500` and `tcp://0.0.0.0:7501` while clients keep using the
connect endpoints.

The broker forwards messages in both directions:

- Data: XSUB → XPUB
- Subscriptions: XPUB → XSUB

### Starting the Broker

```bash
snapper broker
```

Or programmatically:

```python
from snapper.messaging.infrastructure.broker import ZmqBrokerThread

broker = ZmqBrokerThread()
broker.start()
# ...
broker.stop()
```

## Topics

Topic format varies by category (see per-category tables below).

### Market Data

| Topic | Description |
| ----- | ----------- |
| `market.kraken.BTC-USD.candles.1h` | Hourly BTC/USD candles from Kraken |
| `market.kraken.BTC-USD.ticks` | BTC/USD ticks from Kraken |
| `market.kraken_equities.MNQU6-CME.candles.1d` | Daily Nasdaq-100 Micro futures candles from Kraken Equities (note: live `market.*` topics exclude `polygon` — Polygon is replay-only via `market.paper.polygon.…`) |

### Signals

| Topic | Description |
| ----- | ----------- |
| `signals.paper.BTC-USD.rsi_btc_1h` | Paper trading signals |
| `signals.kraken.BTC-USD.live` | Live signals from Kraken |

### Orders & Executions

| Topic | Description |
| ----- | ----------- |
| `orders.commands.kraken.BTC-USD.submit` | Order requests for Kraken |
| `orders.commands.kraken.BTC-USD.cancel` | Cancel requests for an existing Kraken order |
| `orders.commands.kraken.BTC-USD.replace` | Replace/modify requests; executors currently reject with a lightweight `rejected` replace event because atomic replace is not implemented |
| `orders.events.kraken.BTC-USD.executed` | Order executions from Kraken |
| `orders.events.kraken.BTC-USD.submitted` | Order submitted events |
| `orders.events.kraken.BTC-USD.accepted` | Order accepted events |
| `orders.events.kraken.BTC-USD.rejected` | Order rejected events |
| `orders.events.kraken.BTC-USD.cancelled` | Order cancelled events |
| `orders.events.kraken.BTC-USD.expired` | Order expired events |
| `orders.events.kraken.BTC-USD.replaced` | Order replaced events |
| `orders.events.kraken.BTC-USD.unknown` | Ambiguous submit (`OrderData`) or cancel (`OrderEventData`) outcome; non-terminal until venue verification resolves it |

`TradeCommand`, `VenueEvent`, and `TradeProjectionCheckpoint` are durable
database artifacts used by the trade runtime. They are not additional ZMQ topics.

### Portfolio Account Invalidation

| Topic | Description |
| ----- | ----------- |
| `portfolio.accounts.{wallet_public_id}` | Thin `AccountStateChangedEventData` invalidation emitted after a venue-account snapshot or reconciliation evaluation commits |

The payload carries wallet, exchange, mode, commit kind, and the standard
provenance envelope; it deliberately carries no balances or reconciliation
view. Browser clients subscribe to `portfolio.accounts.`, invalidate active
portfolio-account queries, and rebuild the fail-closed projection through
`GET /api/portfolio/accounts`. A 60-second safety-net poll heals dropped or
missed frames. Subscription requires `read:account_state`, and bridge fan-out
uses the operator-grant accessible-wallet set for per-frame fan-out. REST
account reads additionally accept personal `wallet_user_read_grants`; those
grants do not currently widen this WebSocket filter.
Malformed frames and topic/payload wallet mismatches fail closed.

### System

| Topic | Description |
| ----- | ----------- |
| `system.heartbeats.executor.{exchange}` | Executor heartbeat for the single-wallet template path (4 segments) |
| `system.heartbeats.executor.{exchange}.{wallet_short}` | Per-wallet executor heartbeat (5 segments). `wallet_short` is the **last** 12 lowercase hex characters of the wallet UUID (see `snapper.core.wallet_short`) |
| `system.heartbeats.strategy.{name}` | Strategy heartbeat (e.g. `strategy.rsi_btc_1h`) |
| `system.heartbeats.feed.{exchange}` | Feed heartbeat (e.g. `feed.kraken`, `feed.paper.kraken`). The API-side market-data watchdog reads the delay of trade-built candles from it |
| `system.heartbeats.marketdata.{exchange}` | Synthetic exchange-silence heartbeat from the API-side market-data watchdog; WARNING bursts on whole-exchange candle silence drive the `critical_system_error` alert pipeline (distinct from `feed` on purpose so its WARNING frames satisfy the 3-consecutive gate). A feed whose trade-built candles come minutes late gets the same burst with `degraded_code: candles_behind`, and one HEALTHY frame per tick with `recovered_code` while it is on time. An exchange with fresh candles gets one HEALTHY frame per tick, so that a second outage alerts again |
| `system.heartbeats.trade_integrity.{m1\|m2}` | Incremental trade-integrity monitor status; WARNING bursts report violations or excessive completed-coverage lag |
| `system.heartbeats.ai_delegate.global` | Synthetic AI-delegate liveness and response heartbeat; WARNING bursts report no live delegate or a recent unanswered review through the existing `critical_system_error` pipeline, with `degraded_code: reviewer_offline` or `reviews_unanswered` |
| `system.heartbeats.ai_research.global` | Synthetic heartbeat about the research agent, from the same watchdog; WARNING bursts with `degraded_code: no_market_view` report that its last market view has expired |
| `system.heartbeats.host.disk` | API host disk-pressure heartbeat from `SystemMetricsSnapshotter` |
| `system.egress.snapshot` | Read-only process-local egress pool snapshot for API aggregation |
| `system.egress.transfer` | Read-only snapper-egress WireGuard transfer samples for API route load |
| `system.settings` | Names a setting that changed or was deleted; subscribers read it again from the database |
| `system.symbol_aliases` | Symbol cache invalidation |

Heartbeat `component` values use dot notation matching the topic path after
`system.heartbeats.`: `executor.kraken`, `executor.kraken.019d6ca45f2e`,
`strategy.rsi_btc_1h`, `feed.kraken`, `feed.paper.kraken`, `marketdata.kraken`,
`ai_delegate.global`, `ai_research.global`, `host.disk`.

A strategy heartbeat's `lag_ms` measures time since its last subscriber activity.
Feed heartbeats count toward this age and sequence tracking only when
their full topic and component match a configured feed.
`meta.expected_feeds` lists the publisher keys derived from the strategy's inputs,
such as `kraken` and `paper.kraken`. Each matches one exact feed heartbeat
topic. A key absent from `meta.feed_health` has not been observed during the
current run. Its reported `lag_ms`, once observed, describes the publisher's
worst tracked-symbol silence. `heartbeat_age_ms` measures the time since the
strategy received that publisher's heartbeat.

`meta.closed_candle_age_ms` reports milliseconds since the latest live candle
close observed on each exact live candle input topic. `null` means the input
has no qualifying observation yet. Provisional candles, replay frames and
database warm-up bars do not update this value.

`meta.degraded_code` is `signal_write_hung` once the database has not answered
a signal write within 10 seconds. `meta.degraded_reason` gives the time of the
first such write. Both clear when a later signal is stored, or two hours after
the last write that took too long. If the strategy also reports a problem of its
own or a missing candle, the code is that of the other problem and the reason
names both.

The per-wallet executor heartbeat envelope additionally carries
`meta.wallet_public_id` so
subscribers that prefix-match the 4-segment parent topic can still
disambiguate by reading the payload.

The host disk heartbeat reuses the existing `critical_system_error`
pipeline. The snapshotter publishes HEALTHY, WARNING, and ERROR frames
every tick when the API publisher is wired; the notify rule owns the
three-consecutive non-HEALTHY gate, rolling cooldown, dedup, and fan-out to
active users whose named permission set contains `read:system_status`. The
current matching sets are `ai_reviewer`, `ai_delegate`, `viewer`, `operator`,
and `admin`.

Pool-bearing processes publish `system.egress.snapshot` on the heartbeat
cadence with an `EgressPoolSnapshotEventData` payload. The payload
carries `container` (`<role>@<hostname>`) and `snapshot`, where
`snapshot` is the process-local `EgressPoolStatusSnapshot`, including
per-route `connections` rows for open WebSocket host counts and capped
REST last-seen hostnames. Only hostnames are emitted; URL paths, query
strings, headers, bodies, and authentication material are stripped before
the snapshot leaves the process. The API process subscribes to the exact
topic, caches the latest frame per container by local receive time, and
merges those snapshots into `GET /api/health/egress` without changing
routing decisions.

The `snapper-egress` sidecar publishes `system.egress.transfer` on the
same cadence with an `EgressTransferEventData` payload. Each interface row
contains `interface`, `socks5_listen_port`, cumulative `rx_bytes` and
`tx_bytes`, optional byte-per-second rates, `latest_handshake_at`,
`counter_reset`, and `sampled_at`. The API caches the latest sample per
interface by receive time and joins transfer data onto
`GET /api/health/egress` routes by SOCKS5 listener port. Ambiguous port
joins are left null.

Executor heartbeats derive `status` from supervised-loop health instead of
reporting a fixed healthy value. ERROR fires on an active loop death streak
of at least 600 s, no successful reconciliation pass for 900 s, or an order
command in flight for 600 s; WARNING fires on 2+ deaths within an active
streak, reconciliation progress age of at least 300 s, a command in flight
for 120 s, an unhealed accept-event backlog, confirmed cancel terminals not
yet recorded (`meta.unrecorded_order_terminals`), or parked ambiguous submits
awaiting venue verification. A death streak counts as active only while its
last death is younger than 300 s, so a loop that died once and then
self-healed never ages into a false alarm. `lag_ms` carries the
reconciliation progress age and `meta.status_reasons` lists the
human-readable reasons; if the status computation itself raises, the frame
still publishes as WARNING with the failure recorded in `status_reasons` —
a broken computation can cause neither heartbeat absence nor a false
healthy report. Executor heartbeats also carry venue REST reconciliation
health in `meta.venue_recon_failure_count`, `meta.venue_rest_reachable`,
`meta.venue_health_halt_recommended`, `meta.venue_health_recovered`, and
`meta.last_venue_recon_error`. Three consecutive failed reconciliations
recommend a halt; two consecutive periodic ones that the venue answered
report recovery.
An executor that isn't running sends no heartbeat, with one exception: if its start
takes longer than a minute, it sends ERROR frames with `meta.degraded_code:
start_unfinished`, `meta.venue_health_halt_recommended: true` and the age of the
start in `lag_ms`.
When a held `order_terminal` entry is dropped — on retry-map eviction at the
bounded limit, after an unresolvable retry with missing/empty identifiers on a
SQL repository, or at executor shutdown — the executor counts each distinct
stuck terminal once per episode in `meta.unrecorded_order_terminal_drop_count`
and logs one WARN per episode pointing operators to the G3-C repair tool
(`snapper repair-cancel-targets`).

The executor also increments `meta.requested_cancel_terminal_held_count` and
logs one G3-C WARN per held requested-cancel episode for each client order ID.
The episode ends when the evidence is recorded, the order is forgotten, or
the executor stops. For an untracked order, dropping its retry entry also
ends the episode. If a retry drops a requested cancel because its identifiers
are still incomplete, it logs the first drop at CRITICAL alongside the G3-C
drop WARN.

When a stream cancellation or expiry is held for retry, the executor leaves
the `Order` row non-terminal, skips the stream terminal publish, and keeps the
order tracked. On executors that recheck disappeared orders, the next
reconciliation cycle (about 60 s) can record the evidence and publish the
stream terminal. The executor attempts the `Order` row update after it
records the evidence, publishes any reported fills and finishes any
review of the terminal quantity.
If the update fails, the executor still publishes and keeps the order tracked
so reconciliation can retry the update. After a successful publish, later
attempts to update that row skip the publish. After a restart that loses the
in-memory retry map, the still-active `Order` row remains eligible for startup
recovery.

Before a stream cancellation, an expiry or a venue-confirmed cancel request
ends tracking, the executor publishes the order's recorded but unpublished
fills in order. If one still cannot publish, or the order's fill recovery is
blocked, the terminal is held the same way: the `Order` row stays
non-terminal, the order stays tracked, and reconciliation replays the fills
before it projects the terminal. A confirmed cancel request still answers
with `cancelled`, as it does for held terminal evidence.

After three consecutive venue reconciliation failures, the coordinator
uses the heartbeat to halt known real shard keys for the matching
exchange/wallet scope and to drop new cold-path signals for that scope.

The launcher also publishes on the per-wallet executor topics: when a
per-wallet executor exhausts its restart budget and is parked, the launcher
emits bursts of three synthetic ERROR heartbeats on the instance's own
topic, spaced 2 s apart so every frame clears the bridge's
per-subscription forwarding throttle, re-bursting hourly while the name
stays parked. These frames are recognizable by `meta.synthetic: true`,
`meta.origin: "launcher"`, and `meta.reason: "restart_budget_exhausted"`;
they drive the existing critical-system-error alert pipeline without any
new topic family. A successful restart or stop unparks the name and cancels
the burst mid-flight.

### Admin

Cross-cutting administrative notifications fanned out to every
backend subscriber that cares about user/operator state changes.

| Topic | Description |
| ----- | ----------- |
| `admin.user_deactivated` | A user (or AI delegate) was deactivated; immediate revocation hook for in-process token caches, WebSocket close fanout, and notification fan-out via the notify sidecar. Auth listeners also poll the DB-backed `users.is_active=False` registry as broker-outage fallback |
| `admin.membership_revoked` | A human viewer was detached from a desk; post-commit wake-up for token-cache invalidation, WebSocket retirement, and queued desk-notification cancellation |
| `admin.scope_granted` | `create_grant` published a new active scope row (instrument-exclusive grant just inserted) |
| `admin.scope_handed_over` | `handover` finalized a scope handover (old row closed, new row open, both committed) |
| `admin.scope_revoked` | `revoke_grant` closed an active scope row; revoke hook for any subscriber holding cached principal state |

Shape: `admin.{resource}` — exactly 2 segments. The validator only
enforces the 2-segment shape; the `resource` token itself is not
character-class-checked, so consumers must use the payload's
`type` discriminator as the authoritative routing hint.

`admin.membership_revoked` is a backend-internal event and is intentionally
kept outside generated REST/WebSocket client schemas. `UserService` is its sole
publisher and sends it only after the SCD2 membership close and any primary
promotion have committed. Its payload identifies the closed membership,
target user and username, removed operator, detach time, initiating user,
optional promoted primary operator, and reason. The event is a wake-up signal;
the committed database remains authoritative.

The consumers are:

- `TokenManager`, which invalidates every positive verification-cache entry
  for the target. Request-path verification also checks non-admin operator
  claims against current memberships, and the five-second database fallback
  evicts users with stale cached token JTIs or membership claims if the event
  is lost;
- `WebSocketAuthManager`, which snapshots the target's sockets, then retires
  and closes only connections fenced by the revoked membership generation or
  the post-detach active-token inventory. A delayed event therefore preserves
  a later active login. Its five-second database scan applies the same token
  and per-connection membership reconciliation during broker outages;
- the notify sidecar, which cancels queued deliveries for the exact
  `(user_public_id, operator_public_id)` membership while preserving deliveries
  for other desks. Cancellation is bounded by the event's detach time, inclusive,
  so delayed or duplicate events cannot cancel deliveries created after a later
  reattachment. A database membership check after the durable attempt bump and
  immediately before provider admission prevents a lost event from starting a new
  send under detached authority. A network call already admitted before the
  detach commit may still complete.

Attachment intentionally has no matching `admin.membership_granted` topic:
new membership takes effect when the target next logs in and receives a fresh
principal.

### Accruals

Funding / rollover / borrow ledger entries that affect mark-to-market.

| Topic | Description |
| ----- | ----------- |
| `accruals.kraken_futures.BTC-USD-PERP.funding` | Perpetual funding |
| `accruals.kraken.EUR-USD.rollover` | FX rollover |
| `accruals.kraken.BTC-USD.borrow` | Borrow interest |

Shape: `accruals.{exchange}.{instrument}.{accrual_type}` (4 segments).
`accrual_type` must be one of `funding`, `rollover`, `borrow`.

### Alerts

Per-user alert fanout. The notification sidecar consumes domain topics
(`orders.events.`, `plans.decisions.`, `system.heartbeats.`, and
`bus.portfolio_drift_episode`), persists
each alert, publishes it as an `AlertEventData` frame on this topic
family before provider fanout, and also sends APNs and optional Android FID hints;
the WS bridge is the consumer, forwarding frames to authenticated
WebSocket clients with per-user scope enforcement. A periodic database
scan in the same sidecar recovers open drift episodes whose real-time
`bus.portfolio_drift_episode` frame was lost. It uses the same owner
resolution, alert-row builder, and `drift.<episode_public_id>` identity as
the bus rule; the insert claim is transaction-serialized so the two paths
cannot double-page.

The sidecar also scans the live halt latch every five seconds and pages each
latched episode once, whatever triggered it. No bus event is involved, so a
lost frame cannot hide a stop. Recipients are the owners of every active live
wallet and every user with `reset:live_halt`. The identity is
`live_halt.<episode_id>`.

Once a minute the sidecar also reads the live records of the futures target
keeper from the `futures_keeper_records` table. If a position may still be open
15 minutes after it had to be closed, the owners of its wallet and every user
with `reset:live_halt` get a safety-critical `critical_system_error` alert. The
alert repeats every 15 minutes until the records show that nothing is left. The
scan needs only the database, so it works when the keeper itself is down.
Closing the position by hand on Kraken does not end the alert. The keeper has to
run again and record the end. The identity is
`live_wallet_keeper.<client_order_id>.<n>`, where the ID is that of the opening
order and `n` counts the quarters of an hour since the position had to be closed.

The sidecar also remembers when it last heard each live strategy. If one that
holds a position or has a working order sends no heartbeat for five minutes, the
owners of its wallet and every user with `reset:live_halt` get a safety-critical
`critical_system_error` alert. The alert repeats every 15 minutes, or once a day
for a strategy that is disabled. Two scans have to find the silence with no
heartbeat in between, so a strategy that has just been started isn't reported
before its first heartbeat. An order of an execution plan doesn't count, and
neither does one that another live strategy on the same wallet and market has
sent. That strategy is checked itself. If Snapper can't read what an enabled
silent strategy has open, only users with `reset:live_halt` are told. After a
restart of the sidecar the five minutes start again. Time that the sidecar
spends on another message doesn't count as silence. A position that was closed
by hand at the exchange can keep the alert going until its fill is booked. The
identity is `live_wallet_silent.<process>.<wallet>.<n>`.

Android provider messages are separate data-only hints containing opaque configuration,
binding, registration and alert IDs plus a fixed expiry. They do not forward the
private `AlertEventData` payload. The client fetches authorized details in the
foreground; see [Android push](android-push.md). Existing WebSocket payloads and APNs
content remain unchanged.

The full-fill rule checks wallet, operator, author, instrument, side and
available venue identity before requiring a single matching command. It uses
`order_fill_full.command.<command_public_id>` for deduplication. During an
upgrade, stop the old publishers and notification consumers together and
check for historical full-fill alerts before starting the new versions.
The command key cannot identify an older alert keyed only by client order ID.
If such rows exist, assess replay separately. Suppressing all uses of a client
order ID could hide a different order.

| Topic | Description |
| ----- | ----------- |
| `alerts.<user_public_id>.order_fill_full` | The cumulative fill covers the quantity on a matching create or submit command. A terminal partial fill retains its author on the execution event and produces no full-fill alert. The sidecar records the alert and its deliveries once per recipient and command ID, even on a terminal replay. |
| `alerts.<user_public_id>.order_rejected` | The venue or a Snapper safety check rejected the order (safety-critical). A live order without a user that could reduce a position (including a Kraken Spot cash buy whose base is the wallet's settlement currency) notifies the wallet's owners, or the users with `read:system_status` when it has none, at most once every 15 minutes per wallet and instrument. A refusal that may still be retried counts separately, so it never hides a final one. The same alert covers a live strategy close that the coordinator refused before an order existed |
| `alerts.<user_public_id>.order_unknown` | Order submit (`OrderData`) or cancel (`OrderEventData`) outcome ambiguous — non-terminal UNKNOWN pending venue verification (safety-critical; user-scoped, with `read:system_status` recipient fan-out for strategy orders) |
| `alerts.<user_public_id>.position_stop_loss_fired` | Stop-loss fired on an open position |
| `alerts.<user_public_id>.margin_warning` | Margin-related rejection, with the recipients of `order_rejected` |
| `alerts.<user_public_id>.critical_system_error` | Critical system error |
| `alerts.<user_public_id>.drift` | Portfolio drift episode opened or resolved; open pages are safety-critical and deduplicated by episode public ID |
| `alerts.<user_public_id>.live_halt_latched` | Wallet-wide live halt (safety-critical initial page and at most one protection follow-up per recipient and episode) |

Shape: `alerts.{user_public_id}.{alert_type}` (3 segments). `user_public_id`
must be a UUID7; `alert_type` is the discriminated union in the
`AlertType` Literal — the validator pulls the set via
`typing.get_args(AlertType)` so adding a new alert type to the
schema flows through automatically.

### Plan Decisions

Bracket / trailing-stop / execution-plan decisions, emitted by the
`PlanExecutorService` through a durable outbox written in the same
transaction as each `ExecutionPlanDecision` SCD2 insert. The service
attempts the ZMQ publish immediately, marks the outbox row `sent` after
success, and retries pending rows with capped exponential backoff from a
background drain loop after broker outages; the same drain also runs once
at startup, so decisions that never published before a restart replay
from their durable rows. A row whose third publish attempt fails is
marked `failed` terminally. The notify sidecar subscribes to turn
stop-loss / trailing-stop fires into configured-provider notifications (take-profit fires are
explicitly excluded as non-loss outcomes).

| Topic | Description |
| ----- | ----------- |
| `plans.decisions.<plan_public_id>` | One topic per execution plan; payload carries the decision frame |

Shape: `plans.decisions.{plan_public_id}` (3 segments) with `plan_public_id`
in UUID7 form.

### AI Reviews

Outbound delegate-consultation frames for the human-in-the-loop review
queue. The bridge applies a per-frame scope filter so only delegates with
matching live wallet and instrument grants receive frames. Every granted
delegate receives the same single request publication;
`selected_delegate_public_id` determines who may answer before
`fanout_after`, not transport delivery. The fanout scanner opens a database
CAS window and publishes no second request frame. Non-delegate WebSocket
principals fail closed for this topic family even if they somehow request a
subscription.

| Topic | Description |
| ----- | ----------- |
| `ai_reviews.<user_public_id>.<strategy_public_id>.request` | Strategy is asking for review; published once to granted delegates |
| `ai_reviews.<user_public_id>.<strategy_public_id>.decision_ack` | Operator's decision acknowledged |
| `ai_reviews.<user_public_id>.<strategy_public_id>.caps_violation` | Caps violation after approval |

Shape: `ai_reviews.{user_public_id}.{strategy_public_id}.{suffix}` (4 segments).
Both ID segments are UUID7; `suffix` is one of the three frame
discriminators above. The payload must include string
`wallet_public_id` and `instrument_public_id` values so the bridge can
check the delegate's grant before forwarding.

### AI Research

`ai_research.` is the registered WebSocket subscription root for research-round
wakes. It belongs to its own `ai_research` authorization category and requires
the effective `submit:market_view` permission. The current `ai_researcher`
named set contains it. The `ai_reviews.` category instead requires both
effective `read:signals` and `create:orders`; the current `ai_delegate`,
`operator`, and `admin` named sets contain both, while `ai_researcher` does not.
Concrete research frame shape is `ai_research.{round_public_id}.request` (3
segments), where the round identifier is UUID7 and `request` is the only valid
suffix. The `ai_research.request` payload repeats `round_public_id` and carries
the server-owned `trigger`. The round is already committed before this
best-effort wake is published.

### Backtest

Per-run lifecycle and progress events.

| Topic | Description |
| ----- | ----------- |
| `backtest.<wallet_public_id>.<run_public_id>.started` | Run kicked off |
| `backtest.<wallet_public_id>.<run_public_id>.progress` | Periodic progress tick |
| `backtest.<wallet_public_id>.<run_public_id>.milestone` | Engine progress milestone — payload's `milestone` field is one of `25pct`/`50pct`/`75pct` (`BacktestProgressMilestone` Literal) |
| `backtest.<wallet_public_id>.<run_public_id>.completed` | Run finished |
| `backtest.<wallet_public_id>.<run_public_id>.failed` | Run failed |
| `backtest.<wallet_public_id>.<run_public_id>.cancelled` | Run cancelled |

Shape: `backtest.{wallet_public_id}.{run_public_id}.{event}` (4 segments).
`wallet_public_id` and `run_public_id` are UUID7; `event` is drawn from
`BacktestProgressEvent` in [data.py](../src/snapper/messaging/schemas/data.py)
— the validator's `BACKTEST_EVENTS` set is derived via
`typing.get_args(BacktestProgressEvent)` so the wire schema and the
validator share one source of truth. Subscription-only prefixes
(`backtest.`, `backtest.{wallet}.`, `backtest.{wallet}.{run}.`) are
accepted on the `subscribe.py` / `bridge.py` paths.

### Bus

Internal cross-service event bus over the shared broker.

| Topic | Description |
| ----- | ----------- |
| `bus.delegate_offline` | Delegate session torn down |
| `bus.ai_review_decision` | AI review decision recorded — fast-path fanout to the in-process AI review bus listener that resolves the strategy's await future (WS fanout of the operator's ack is the separate external `ai_reviews.<user>.<strategy>.decision_ack` topic). The matching `bus.ai_review_request` topic is intentionally NOT published today |
| `bus.caps_violation_after_ai_approve` | Caps violation post-approval |
| `bus.portfolio_drift_episode` | Notify-only committed drift episode `opened` / `resolved` transition; emitted after reconciliation commit and never used to trade, rebase, or mutate portfolio truth |
| `bus.recovery_refusal` | Notify-only notice that the trader refuses every order, or the orders of one live market, until a restart: recovery could not verify the recorded positions, or a fill had no owner. The trader repeats it every minute, so a lost frame only delays the alert; the notifier stores one alert per user, start and cause |
| `bus.strategy_close_refused` | Notify-only notice that the coordinator refused a live strategy close before an order existed; a lost frame means no alert. While recovery is uncertified and no engine exists, a repeated flat target is reported even if nothing is open. A one-shot round trip sends it too, once, when it ends as an incident after its buy was admitted, for example at the exit deadline. For one leg of a broken pair the guard scanner sends it with `paired_leg` set: `waiting` when the leg is still open after 60 seconds, `manual` once only an operator can close the leg. The plan service sends it with `stop` set for a live bracket or trailing-stop plan: `waiting` when a limit starts to refuse its close, and again every 16 minutes while that goes on, `ended` when the plan ends as `failed` before its close was stored. `plan_public_id` then names the plan |
| `bus.unmatched_fill` | Notify-only notice that a live executor dropped a fill that matches no order and is not booked yet, or could not be checked (`is_checked: false`, also for a fill without an execution ID). The executor sends one notice per venue order, three times within six minutes in case a frame is lost, and stops when the fill is booked; the notifier stores one alert per user and venue order |

Shape: `bus.{name}` (2 segments) where `name` matches
`[a-z][a-z0-9_]*` (snake_case). The payload's
`StrictDataSchema.type` discriminator is the authoritative routing
hint; the validator only enforces structural shape so the schema
layer can reject unknown payload types.

### Process Manager Events

Snapshot + per-run events emitted by `ProcessLauncherService` whenever
the configured set of processes changes or a run transitions. Frontend
subscribes via `wsDispatcher` and uses these to invalidate React Query
caches (no REST polling).

| Topic | Description |
| ----- | ----------- |
| `processes.events.summary.<instance_id>` | Full snapshot of every configured process's current status (start/stop/crash/completion transitions) |
| `processes.events.configured.<instance_id>` | Snapshot of currently-known process names. Emits in four places: `create_process_config` (persisted-config-row create), `spawn_per_wallet_executors` (per-wallet executor instances appear), `update_process_config` (desired-state mutation), and `update_process_config_parameters` (strategy scope editor). It does NOT fire on persisted-row delete or on per-wallet teardown today. The snapshot's `process_names` is the union of persisted config names and `instance_configs.keys()`. |
| `processes.events.runs.<process_name>` | Per-run lifecycle transitions: `running` / `succeeded` / `failed` / `cancelled` |
| `strategies.events.list.<instance_id>` | Snapshot of canonical class paths for every STRATEGY-role process config (drives the Strategies view) |

Shape: 4 segments. The instance-id / process-name tail must match
`[A-Za-z][A-Za-z0-9_-]*` (regex `_PROCESSES_TOPIC_NAME_PATTERN`).
Numeric `SNAPPER_COORDINATOR_INSTANCE_ID` values are converted to
topic-safe slugs by `ProcessLauncherService.coordinator_topic_slug()`;
the default instance therefore emits on `coord-0`, and instance 7 emits
on `coord-7`. The launcher emits these best-effort: if no
`MessagePublisher` is wired the helper no-ops, and send failures are
logged without corrupting process state.

The desired-state control plane adds two further ZMQ topic families that
are validated by `validate_topic` but deliberately kept off WS RBAC (the
payload HMAC signature, not a topic ACL, is the trust boundary). After a
`PATCH /api/processes/{name}/desired-state`, the API coordinator publishes
a signed `ProcessCommandData` nudge on `processes.commands.<coordinator>`
(3 segments) so the owning coordinator reconciles immediately, and that
coordinator replies with `ProcessCommandAckData` on
`processes.events.command_ack.<coordinator>` (4 segments) so the API's
blocking PATCH resolves against the ack (falling back to the periodic
reconcile when no publisher/registry is wired or the ack times out).

## Message Data Classes

All messages use typed Data classes (Pydantic) from `snapper.messaging.schemas.data`.
Every Data class inherits from `StrictDataSchema` and carries:

| Field | Type | Description |
| ----- | ---- | ----------- |
| `public_id` | string | UUID7 external identifier, stable across REST and WS |
| `type` | string | Literal type discriminator |
| `timestamp` | datetime | Message creation time |
| `session_id` | string | UUID7 of the producer process session (required at construction) |
| `sequence_id` | int | Monotonic counter per topic within the session (required at construction) |
| `topic` | string \| None | Routing key stamped onto the payload by `publish_to()` at the publish call site; `None` on REST-only items and control frames |

`session_id` and `sequence_id` are allocated by producers from a shared
`SequenceTracker` before the payload is constructed. `MessagePublisher.send()`
serializes and forwards the already-complete payload without modifying provenance.
Consumers can use these fields to detect message loss and producer restarts.

`messaging.schemas.messages` remains the parser/registry module: it
exposes `parse_message()`, `MessageParseError`, `GapEnvelope`,
`MarketDataMessage`, and `MESSAGE_TYPE_MAP`.

### TickData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import TickData

tick = TickData(
    public_id="019e1a2b-0000-7000-8000-000000000101",
    session_id="019e1a2b-0000-7000-8000-000000000001",
    sequence_id=1,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="kraken",
    bid=41990.0,
    ask=42010.0,
    last=42000.0,
    volume=0.5,
)
```

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"tick"` |
| `public_id` | string | UUID7 external identifier |
| `instrument` | string | Instrument symbol |
| `exchange` | string | Exchange name |
| `bid` | float \| None | Best bid price |
| `ask` | float \| None | Best ask price |
| `last` | float \| None | Last traded price |
| `volume` | float | Volume |
| `is_delayed` | bool | Whether the feed delivers exchange-delayed ticks (e.g. ~10 min for TradFi index futures); strategies must gate on this before treating the price as current |
| `is_extended_hours` | bool \| None | Whether the tick occurred during an extended-hours TradFi session; `None` means the feed does not distinguish extended-hours ticks |
| `timestamp` | datetime | Timestamp |
| `session_id` | string | Producer session (inherited) |
| `sequence_id` | int | Monotonic counter per topic or logical stream (inherited) |

### CandleData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import CandleData

candle = CandleData(
    public_id="019e1a2b-0000-7000-8000-000000000102",
    session_id="019e1a2b-0000-7000-8000-000000000001",
    sequence_id=2,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="kraken",
    timeframe="1h",
    open_at=datetime(2026, 1, 18, 12, 0, tzinfo=UTC),
    open=42000.0,
    high=42500.0,
    low=41800.0,
    close=42300.0,
    volume=1234.56,
)
```

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"candle"` |
| `public_id` | string | UUID7 external identifier |
| `instrument` | string | Symbol |
| `exchange` | string | Exchange |
| `timeframe` | string | Timeframe (`1m`, `5m`, `1h`, etc.) |
| `open_at` | datetime | Exchange-provided candle interval start time |
| `open` | float | Open price |
| `high` | float | High |
| `low` | float | Low |
| `close` | float | Close price |
| `volume` | float | Volume |
| `vwap` | float \| null | Volume-weighted average price (optional) |
| `trades` | int \| null | Number of trades in the candle (optional) |
| `complete` | bool | Whether the bar's window has closed. `false` marks a provisional intra-minute update of a still-forming bar (the "living" candle a UI redraws in place); `true` marks the final bar. Defaults `true`. Native 1m bars derive it best-effort from the timeframe window; synthesized bars carry the aggregator's trustworthy-boundary flag. |
| `timestamp` | datetime | Timestamp |

### SignalData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import SignalData

signal = SignalData(
    public_id="019e1a2b-0000-7000-8000-000000000201",
    wallet_public_id="019e1a2b-0000-7000-8000-000000000301",
    session_id="019e1a2b-0000-7000-8000-000000000010",
    sequence_id=1,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="paper",
    side="buy",
    strength=0.85,
    reason="RSI <= 30",
    strategy_name="rsi_btc_1h",
    price=42000.0,
    fired_at=datetime.now(UTC),
)
```

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"signal"` |
| `public_id` | string | UUID7 external identifier |
| `instrument` | string | Symbol |
| `exchange` | string | Target exchange |
| `side` | string | `"buy"` or `"sell"` |
| `strength` | float | Signal strength from 0.0 to 1.0 for paper and replay, or target base quantity on a live exchange |
| `max_close_base_qty` | decimal string \| None | Optional positive, finite base-asset ceiling for a live long close with a zero target |
| `reason` | string | Reason |
| `strategy_name` | string | Strategy name (required for paper exchange signals) |
| `price` | float \| None | Suggested entry/exit price (optional) |
| `fired_at` | datetime | Domain time when signal was generated |
| `timestamp` | datetime | System timestamp |
| `paired_group_id` | string \| None | Paired-execution group identifier; unset for standalone signals |
| `paired_group_size` | int \| None | Number of legs in the group (must be >= 2) |
| `paired_group_index` | int \| None | This leg's position in the group (`0 <= index < size`) |
| `paired_group_policy` | string \| None | Coordination policy: `simultaneous` or `sequential_handoff` |
| `paired_group_key` | string \| None | Canonical sorted `{exchange}:{instrument}:{mode}` leg-set key |
| `wallet_public_id` | string | Owning wallet public id. The schema defaults to empty, but the trade coordinator drops signals whose wallet is empty or whitespace-only before engine/group persistence. |
| `operator_public_id` | string \| None | Operator scope |
| `user_public_id` | string \| None | User scope |
| `ai_review_public_id` | string \| None | Citation of an approved AI delegate review (CONSULT outcome), threaded into the attribution-aware caps gate |
| `ai_review_dispatch_version` | int \| None | Companion dispatch version for the bridge dedup contract (carried transport-only) |

Paper signals (`exchange == "paper"`) require `strategy_name` to be set. The schema
enforces this invariant at construction time so invalid paper signals cannot be created.

A live flat signal carrying `max_close_base_qty` sells up to the smaller of
the held quantity and the supplied ceiling, rounded down to the venue lot.
Any remainder is the expected result of that signal. A short position or a
nonzero target with a ceiling is refused. Paper accepts and ignores the
ceiling. A producer can send an exact decimal string such as `"0.00006"`.
Omitting the field keeps the existing sizing behavior and wire shape. Updated
readers accept older frames. Older strict readers reject frames carrying the
new field, so deploy readers before producers start sending it.

Missing or blank string wallets are a normal coordinator refusal: the next
valid signal can still be processed. Explicit JSON `null` is rejected by the
signal schema before routing; this refusal does not provide recovery from all
malformed frames. Nonblank wallet spelling is preserved.

The paired-group descriptor is fail-closed and all-or-nothing: a model
validator requires either every `paired_group_*` field unset (a standalone
signal) or all five set together, with `paired_group_size >= 2`,
`0 <= paired_group_index < paired_group_size`, and a non-empty
`paired_group_key`. The descriptor (without `paired_group_key`) is also
carried transport-only on the downstream order schemas —
`OrderRequestData`, `OrderData`, `ExecutionData`, and `OrderEventData` —
so subscribers can attribute order flow to its paired group.

### OrderRequestData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import OrderRequestData

order = OrderRequestData(
    public_id="019e1a2b-0000-7000-8000-000000000301",
    session_id="019e1a2b-0000-7000-8000-000000000020",
    sequence_id=1,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="kraken",
    client_order_id="ord_123",
    side="buy",
    order_type="limit",
    price=42000.0,
    quantity=0.1,
    strategy_id="rsi_btc_1h",
    mode="live",
)
```

`order_type` carries the core order-type vocabulary — `market`, `limit`,
`stop`, or `stop_limit` (the `OrderType` Literal). Venue wire spellings
such as `stop-loss` / `stop-loss-limit` never appear in
`orders.commands.*` or `orders.events.*` payloads: the executor
translates to each venue's wire contract at the venue boundary,
immediately before the exchange call. `stop_price` is the trigger
price, required for `stop` / `stop_limit` orders — before any venue
send, the executor refuses a stop-typed request without a trigger (and
any order type outside the core vocabulary), publishing a definitive
`rejected` and recording a durable `order_rejected` venue event.

### ExecutionData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import ExecutionData

execution = ExecutionData(
    public_id="019e1a2b-0000-7000-8000-000000000401",
    session_id="019e1a2b-0000-7000-8000-000000000030",
    sequence_id=1,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="kraken",
    client_order_id="ord_123",
    exchange_order_id="KRAKEN-456",
    side="buy",
    price=42000.0,
    size=0.1,
    last_size=0.1,
    last_price=42000.0,
    fee=0.001,
    fee_asset="USD",
    status="filled",
    executed_at=datetime.now(UTC),
)
```

### OrderData

`OrderData` is the canonical event for order state. It carries the request-time
margin metadata (`leverage`, `reduce_only`) all the way to subscribers and the
REST `/orders` endpoint, so the frontend can render shorts and reduce-only
intent.

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import OrderData

order_status = OrderData(
    public_id="019e1a2b-0000-7000-8000-000000000501",
    session_id="019e1a2b-0000-7000-8000-000000000020",
    sequence_id=2,
    timestamp=datetime.now(UTC),
    instrument="BTC-USD",
    exchange="kraken",
    client_order_id="ord_123",
    exchange_order_id="KRAKEN-456",
    side="sell",
    order_type="limit",
    size=0.1,
    filled_size=0.0,
    status="accepted",
    price=42000.0,
    created_at=datetime.now(UTC),
    leverage=3,
    reduce_only=False,
)
```

### HeartbeatData

```python
from datetime import UTC, datetime

from snapper.messaging.schemas.data import HeartbeatData

heartbeat = HeartbeatData(
    public_id="019e1a2b-0000-7000-8000-000000000601",
    session_id="019e1a2b-0000-7000-8000-000000000001",
    sequence_id=1,
    timestamp=datetime.now(UTC),
    component="zmq_broker",
    status="healthy",
    sequence=1,
    lag_ms=5,
)
```

### ProcessSummaryEventData

Full snapshot published on `processes.events.summary.<instance_id>`
whenever the launcher detects a status transition. Frontend replaces
its React Query cache entry wholesale — no diff reconciliation.

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"process_summary_event"` |
| `coordinator` | string | Topic-safe slug of the emitting node (default `coord-0`); mirrors the topic suffix so consumers can attribute rows to the coordinator that sampled them |
| `coordinator_label` | string \| None | Human-readable container label (`API` / `Feed` / `Strategies`) derived from the emitting node's autostart profile, `None` for the single-container `ALL` profile; lets consumers render a friendly name instead of the raw `coord-<id>` slug |
| `processes` | list[`ProcessSummaryItem`] | Unordered snapshot of per-process rows (configured first in repository row order, then runtime per-wallet instances — consumers must not rely on this order) |
| `snapshot_at` | datetime | Bus time the snapshot was assembled |

`ProcessSummaryItem` fields: `name`, `running`, `enabled`, `role`,
`lifecycle`, `active_public_id`, `rss_bytes` (int | None, subprocess
resident set size in bytes; `None` for thread-mode/unsampled
processes), `cpu_percent` (float | None, whole-process CPU% which
can exceed 100 on multi-threaded children; `None` under the same
conditions and `0.0` on the first sample after a restart), and
`owned` (bool, default False; True when the emitting node's autostart
profile runs this process or it is locally running — lets consumers
attribute a not-running process to the container that owns it by
profile rather than to whichever node most recently listed it). PID /
command / exit_code are intentionally absent — they only exist for
native subprocesses, so detailed status is fetched via REST when needed.

### ProcessConfiguredEventData

Published on `processes.events.configured.<instance_id>` from four
launcher sites: `create_process_config` (persisted-config-row
create), `spawn_per_wallet_executors` (per-wallet executor
instances appear), `update_process_config` (desired-state
enabled/restart_nonce writes), and `update_process_config_parameters`
(strategy scope editor). The launcher does NOT emit on persisted-row
delete or on per-wallet teardown today. `process_names` is the
sorted union of persisted config names AND
`instance_configs.keys()` at snapshot time.

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"process_configured_event"` |
| `process_names` | list[string] | All configured process names at snapshot time |
| `snapshot_at` | datetime | Bus time the snapshot was assembled |

### ProcessRunEventData

A single process-run lifecycle transition. Per-run (not snapshot) so
consumers can append to their run-history view without re-fetching.

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"process_run_event"` |
| `process_name` | string | Owning process |
| `run_id` | string | Stable identifier for this run |
| `status` | string | `running` / `succeeded` / `failed` / `cancelled` (mirrors `ProcessRunStatusEnum.value`) |
| `started_at` | datetime | Bus time the run kicked off |
| `completed_at` | datetime \| None | Bus time the run finished; `None` while in flight |
| `exit_code` | int \| None | Native subprocess exit code; `None` for async-task processes (the launcher folds non-zero exits into the run record's `error` field) and `None` while in flight |

### StrategyListEventData

Published on `strategies.events.list.<instance_id>` whenever a
STRATEGY-role process config is created or its start/stop state
transitions. The launcher derives the payload from **persisted**
process configs filtered by `role == STRATEGY` — NOT from the
in-memory `StrategyFactory.STRATEGY_CLASSES` registry (which is
static after import time). Frontend uses this to refresh the
Strategies view without REST polling.

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"strategy_list_event"` |
| `strategy_classes` | list[string] | Sorted canonical class paths of every active STRATEGY-role process config |
| `snapshot_at` | datetime | Bus time the snapshot was assembled |

## Publisher

### MessagePublisher (recommended)

`MessagePublisher` sends fully constructed payloads to an explicit `stream_key`.
Producers allocate `session_id` and `sequence_id` from a shared `SequenceTracker`
before constructing the payload, then pass both the topic and payload to
`MessagePublisher.send()`.

```python
import zmq.asyncio
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher, apply_hwm, HWM_MARKET_DATA
from snapper.messaging.infrastructure.publisher import MessagePublisher, SequenceTracker
from snapper.messaging.topics.builders import topic_for_message

ctx = zmq.asyncio.Context()
raw_socket = ctx.socket(zmq.PUB)
apply_hwm(raw_socket, sndhwm=HWM_MARKET_DATA)
raw_socket.connect("tcp://127.0.0.1:7500")

tracker = SequenceTracker()
publisher = MessagePublisher(ValidatedPublisher(raw_socket), tracker)

topic = topic_for_message(candle_data)

await publisher.send(topic, candle_data)
publisher.close()
```

For brevity, the example assumes `candle_data` was already constructed with
`session_id` and `sequence_id` allocated from `tracker`.

One `SequenceTracker` per component process; all `MessagePublisher` instances within that
component share it. Counters survive socket reconnects — only a full component restart
creates a new session.

#### Per-Topic Counters

`SequenceTracker` maintains monotonic counters keyed by **ZMQ topic** (e.g.
`market.kraken.BTC-USD.candles.1m`, `orders.events.kraken.BTC-USD.executed`).
Each topic has its own independent counter. Producers allocate provenance using
the final ZMQ topic string and then pass that same topic to
`MessagePublisher.send()`.

For DB-only writes that do not flow over ZMQ (instruments, users, settings seed
data), the counter key is the destination table name as a logical identifier.

For WS control and REST middleware paths, logical channel names are used:
`server.control`, `server.telemetry`, `rest.control`, `rest.telemetry`.

For paper market data or other cases where the topic cannot be derived from the
payload alone, pass an explicit `topic` override:

```python
topic = "market.paper.kraken.BTC-USD.ticks"
await publisher.send(topic, tick_data)
```

### ValidatedPublisher (low-level)

Direct access to the socket wrapper without `StrictDataSchema` serialization helpers:

```python
import zmq.asyncio
from snapper.messaging.infrastructure.validated_socket import ValidatedPublisher, apply_hwm, HWM_MARKET_DATA

ctx = zmq.asyncio.Context()
raw_socket = ctx.socket(zmq.PUB)
apply_hwm(raw_socket, sndhwm=HWM_MARKET_DATA)
raw_socket.connect("tcp://127.0.0.1:7500")
publisher = ValidatedPublisher(raw_socket)

topic = "market.kraken.BTC-USD.candles.1h"
payload = candle_data.publish_to(topic)
await publisher.send_multipart(topic, payload)
publisher.close()
```

## Subscriber

Subscribing to messages via validated socket wrapper around a raw ZMQ SUB socket:

```python
import zmq.asyncio
from snapper.messaging.infrastructure.validated_socket import ValidatedSubscriber, apply_hwm, HWM_MARKET_DATA
from snapper.messaging.schemas.messages import parse_message

ctx = zmq.asyncio.Context()
raw_socket = ctx.socket(zmq.SUB)
apply_hwm(raw_socket, rcvhwm=HWM_MARKET_DATA)
raw_socket.connect("tcp://127.0.0.1:7501")  # broker XPUB
subscriber = ValidatedSubscriber(raw_socket)
subscriber.subscribe("market.kraken.BTC-USD.")

while True:
    topic, payload = await subscriber.recv_multipart()
    envelope = parse_message(payload.decode())
    print(f"Received {envelope.type} on {topic}")
```

## Market Data Publisher

Built-in publisher for exchange data:

```bash
snapper feed --symbols "BTC-USD,ETH-USD"
```

Programmatically:

```python
from snapper.messaging.publishers.kraken import KrakenMarketDataPublisher

async def run_feed() -> None:
    publisher = KrakenMarketDataPublisher(symbols=["BTC-USD", "ETH-USD"])
    await publisher.start()
```

### Kraken quote and funding snapshots

Set `KRAKEN_QUOTE_FUNDING_CAPTURE_ENABLED=true` before restarting the existing
Kraken Spot and Futures publishers to record minute snapshots for BTC/USD and
ETH/USD. The default is off. Apply database migration `0099` first. The recorder
uses the public ticker messages the publishers already receive.

`market_quote_funding_samples` stores at most one paired row per asset and UTC
minute. Each publisher writes its own side after a two-second queue drain
window. Only native messages received before the minute ends are eligible.
When available, the venue timestamp must fall inside the minute and an older
venue timestamp cannot replace a newer one. Each side preserves native receipt
and venue times, bid and ask, and their displayed sizes in native units. A
reported zero size is retained and a missing size stays null.

The Futures side records the signed fractional funding forecast and its own
observation times. Next funding time must be recognizable as UTC epoch
milliseconds. A forecast may settle at the minute cutoff. The sampler counts
invalid supplied funding times and dropped database writes. Writes run in a
background task with a 250 ms deadline and a dedicated PostgreSQL connection
pool. [Kraken Futures ticker format](https://docs.kraken.com/exchange/api-reference/futures-websocket/ticker)

At full coverage the table receives at most 2,880 paired rows per day, roughly
0.4 MB of fixed-width fields in PostgreSQL before row and index overhead. While
enabled, the Spot publisher prunes rows older than 90 days in bounded batches
at 03:17 UTC.

### Candle Identity Cache

On startup the publisher loads the latest candle `public_id` per
(instrument, timeframe) pair from the database into an in-memory cache.
The startup load is bounded to a recent `open_at` window
(`_CANDLE_ID_CACHE_LOOKBACK`, 2 days) so the warm-up rides the
`(instrument, open_at)` index instead of scanning the full (multi-hundred-
million-row) candles table — an unbounded scan otherwise blocked the
publisher's startup for minutes before its WebSocket connected. Bounding
it is safe: only the *current* open interval needs identity continuity,
and intervals older than the window are closed (no further updates).
When a new tick arrives for an existing candle interval (`open_at` matches),
the cached `public_id` is reused so the same logical candle keeps a stable
identity across ZMQ, WebSocket, and the database.  When `open_at` advances
to a new interval (or falls outside the warm-up window), the key's
deterministic id is used and the cache entry is replaced. This avoids any DB
reads on the hot path.

A candle key's **deterministic id** is a custom UUIDv8 built from SHA-256 of
its instrument, timeframe and opening, with the opening in Unix milliseconds as
its first 48 bits (algorithm `snapper.candle.public_id.v1`, in
`snapper.core.candle_identity`). Every writer that creates a key gives it this
id: the live publishers, the catchup and repair inserts, and the historical
loaders. A write for a key that already has a version adopts the stored id, so
keys created before deterministic ids keep their random UUID7 ids.

The Kraken spot publisher adds a database check before it mints, because its
history catchup and repairs can commit a key before the live consumer
publishes it. For a key that is neither pending in this process nor the
newest cached key, the publisher holds its identity gate and does this:

- It takes a **window identity snapshot**: one fenced read of every known
    instrument's identity at that timeframe and opening, under the same writer
    protocol as the per-key lookup. A snapshot answers for two monotonic
    seconds after its read returned, however long the read took, so a busy
    database does not make every key repeat the read; a key it finds absent reserves its deterministic id, which is
    written into the snapshot at once.
- Every key with a live write of this process that is not known to be
    committed is excluded from the read, because that write may commit while
    the read runs. That means pending reservations, persisted resolutions not
    yet acknowledged, and rows on the writer queue, whatever branch chose
    their identity. A row queued while the read runs joins its exclusions; a
    row queued after the snapshot is installed excludes its instrument unless
    it carries the identity the snapshot holds.
- A catchup or repair write drops the snapshots of its windows before it
    writes, whatever the write's outcome.
- A resolution that reaches the snapshot step with
    `candle_identity_window_snapshot` off discards every installed snapshot.
    Resolutions served by a pending reservation or the newest cached key return
    earlier, so a short off-to-on cycle served only by them can still find a
    snapshot within its lifetime, under its exclusions.
- Every persisted resolution cleans the snapshot state at most once a second,
    at its gated entry, whether snapshots are on and whether the resolution
    succeeds. The 30-minute bound on unacknowledged resolution records limits
    memory; a row still on the writer queue stays excluded through the
    writer's own tracked rows.
- Every other key takes the fenced per-key lookup.

Measured on production on 2026-11-11, the per-key lookup alone cost 5.5 to
9 ms a key in five statements. The consumer meets about 1,600 new 1m keys a
minute, so that came to 8 to 15 seconds of every minute; one window read costs
about 20 ms.

The stated gap is the read's own duration plus up to two seconds of additional
observation staleness. A key the read found absent gets the same deterministic
id from every writer, so a commit missed in that gap differs only if its writer
runs code from before deterministic ids. The heartbeat counts reads of more
than two seconds as `snapshot_reads_slow`. That
includes bypassing a reconciliation wait that starts in between: another
process's catchup or repair that takes the writer fence after the read is not
waited for. Such a commit may not be adopted at publication. The stored row
still keeps one id, but how long a published id can differ from the stored
one is not bounded by that gap. `candle_identity_window_snapshot`
switches the snapshot off; see [configuration](configuration.md).

From the instant `candle_identity_deterministic_from` names, a key whose opening
is at or after it is answered before all of the above: the publisher returns
its deterministic id without the identity gate, a reservation, a snapshot or a
database read, and counts it as `deterministic_answers`. Every writer has
minted that id since before the cutover, so storage holds the same id, in any
process, and the two-second concession does not apply to those keys. Keys that
opened before the cutover, including old frames after a reconnect, keep the
resolution above. The heartbeat reports, as
`meta.venue.candle_identity.deterministic_from`, the cutover the resolver read at
its latest persisted resolution; it is `null` until the first one, so a rollout
or rollback check waits for one resolution after the setting changes.
`snapper check-candle-identities` verifies stored ids read-only (see
[CLI](cli.md)).

### Higher-Timeframe Candle Synthesis

When more than one timeframe is configured (`timeframes` setting, e.g.
`["1m", "1h", "1d"]`), the publisher subscribes to the venue's `1m` stream
**only** and synthesizes every higher timeframe client-side from the finalized
1m candles. Each synthesized bar is published on the same topic family as a
native candle (`market.{exchange}.{instrument}.candles.{timeframe}`), so
subscribers cannot tell a synthesized `1h`/`1d` bar from a venue-native one.

Key properties:

- **UTC boundaries** — every timeframe aligns to UTC (`1d` closes at `00:00`
    UTC, fixed intervals to `floor(unix / interval) * interval`). This matches
    Kraken's native OHLC boundaries and the Polygon historical corpus, so live
    bars line up with backtest/warm-up data.
- **Finalize once** — the venue emits many in-progress frames for the open
    minute; a minute is folded into the higher timeframes exactly once, with its
    final value, when a later minute is observed (per symbol).
- **Emit on close** — a higher-TF bar is published only when its window has
    closed (a finalized 1m at or after the window end, or a scheduled market
    closure, see below). `open_at` is the window START; consumers must treat
    `closed_at = open_at + timeframe` as the true close — do not act on a bar
    before then.
- **Session closes seal their windows** — on a venue with sessions no later 1m
    arrives for a window that ends inside a closure until the next session. The
    Friday `1d` bar of a CME future would wait 49 hours in memory, and a restart
    or a feed break in that time loses it for good. While CME is closed
    (`snapper.core.market_hours`) the Kraken Equities publisher therefore checks
    its CME-group contracts every 30s and emits each window 25 minutes after the
    window's own end: the last `1h` bar of a session at 25 minutes past the close,
    the `4h` and `1d` bars of a Friday at 00:25 UTC. Nothing is filled, so a
    closure still produces no bars of its own. Three rules keep a bar whole:
    - the 25 minutes cover the delay of the public feed, which delivers a minute
      up to about 20 minutes after its end. A minute that is later still is
      dropped from the bars already published, which the late-correction repair
      below then re-derives, and counts in the windows still open;
    - a contract with a minute at or after the listed close trades on, so only the
      live path closes its windows. This covers CME's crypto futures at weekends,
      and gold and oil on half-days, when they trade 90 minutes past the equity
      halt. Such a contract can still lose its last windows to a restart;
    - the last minute of the session was observed for at least one CME-group
      contract that stopped. Otherwise the feed may have died before the close, and
      the windows stay open for the live path or a feed break to resolve.

    Bitnomial contracts (`-BTNL`) share the feed but not the calendar, so the
    closure does not touch them. Two limits remain:

    - a restart in the 25 minutes after a window's end still loses that window,
      because a restart rebuilds only windows that are open;
    - if the feed dies after the session's last minute but before the first later
      trade of a contract that trades on, that contract looks as if it had stopped.
      Its next bars are then published without their end and marked `complete`. The
      liveness check is off while CME is closed, so nothing reports such a feed.

    Strategies receive these bars while CME is closed. No live order can follow for
    the contract itself, because CME contracts are market data only. A strategy that
    observes one and trades another venue decides then, not after the reopen.

- **Persisted (provenance-tagged)** — synthesized bars are published to ZMQ and,
    when a higher timeframe is configured for persistence (off by default —
    `timeframes` defaults to `["1m"]`), also written to the `candles` table tagged
    `source='synthesized'` and carrying the aggregator's `complete`
    trustworthy-boundary flag, under the SAME persist policy
    (`_should_persist_row`) as the `1m` stream. Provenance is `source ∈
    {native, calculated, synthesized}` + `complete` (a trustworthy-boundary
    bool, NOT a full-minute-coverage assertion). `native` = venue-precomputed
    upstream OHLC (Kraken spot `ohlc:1m`, Polygon history, Kraken
    futures/equities 1m REST-aggregate backfills); `calculated` = Snapper-built
    live 1m from the trade/quote stream (Kraken futures/equities, Walutomat —
    tagged from migration 0012 forward); `synthesized` = higher-TF rollups.
    `source` names the MECHANISM that produced the bar, NOT the price it was
    marked on; the `candles.price_basis` column (migration 0040, nullable, no
    CHECK, vocabulary `snapper.core.types.PriceBasis`) names the price.
    Walutomat 1m bars are marked on the venue's top-of-book mid
    `(bid + ask) / 2`, carry no trade print (`trades = 0`) and no volume, and
    are tagged `price_basis = 'quote_mid'`. That convention changed
    FORWARD-ONLY at the cutover: before it those bars carried the venue's
    externally-sourced `forex_now` reference rate, which sat outside the
    tradable spread and could stay frozen for hours. No history is rewritten,
    so a Walutomat row with `price_basis IS NULL` is a pre-cutover
    reference-rate bar and the series is discontinuous at the cutover minute —
    that exact UTC minute is stamped in the deploy note for this change. The
    step was measured before deploy against production quotes: EUR-PLN −8.0
    bps and USD-PLN −4.0 bps, ≈ −0.014 USD on 1520.29 equity, i.e. a phantom
    drawdown of ≈ 1e-5 against the 0.01 threshold that would have forced an
    explicit peak decision, so no risk peak was re-seeded. That measurement
    covered ONLY the majors the wallet basket touches: the exotic pairs' own
    `forex_now`-to-mid step was NOT measured, and on a book as wide as
    TRY-PLN (1197 bps) it may be percent-scale rather than bps-scale. The
    `phantom_dd` ≈ 1e-5 conclusion stands for the basket; it says nothing
    about the exotic series. The candle READ path single-source cutover
    is gated by the `candle_single_source` setting (default OFF): while OFF, the
    `/api/candles` smart route still derives `5m/15m/30m` on-read from the 1m
    cache; when ON, those frames serve single-source from the persisted plane
    (`get_candles`), retiring the on-read `derive_snaps` rollup and closing the
    dual-source hazard. Enable it only after the persisted plane is populated and
    `verify-candle-coverage` passes (else the read would be empty/short). `1m`
    stays cache-served and `1h/4h/1d` are already DB-served regardless.
- **Native 1m persistence is final-only by default** — every native 1m frame is
    published to ZMQ (the living candle), but the `NativeCandleFinalizer` holds
    the in-progress minute and persists one final `complete=True` bar per
    window (later complete corrections may create a new SCD2 version) — on the next minute's first frame (boundary), or via a 30s wall-clock
    flush for an illiquid/stalled symbol, or on shutdown drain. This eliminates
    the intra-minute SCD2 "temporary candle" churn. Operator caveat: a 1m bar's
    DB row therefore lags the live minute by up to one flush interval (~35s); the
    cache/`/api/candles` live reads are ZMQ-fed and unaffected. A hard crash
    loses the held in-memory minute unless a later venue replay or backfill
    restores it; the finalizer itself is not a durable queue.
    Set `persist_intermediate_candles=true` to also persist the in-progress
    `complete=false` frames (superseded by the final).
- **Trade-built 1m corrections retain the whole minute** — emitting a candle
    keeps its full accumulator and stable trade identities within bounded
    retention. Later unique trades update that complete state, preserving
    event-time open/close, extrema, volume, trade count and VWAP; an exact
    identified replay is ignored, and equal unidentified trades remain distinct.
    Conflicting identity payloads or missing retained history are refused rather
    than published as full replacement fragments. Capacity eviction removes
    complete bucket state and its identity history together, fencing off partial
    recreation. A fresh live builder withholds its first observed minute;
    historical backfill supplies its actual coverage boundary and cannot certify
    a partial leading minute. Idle flush retains correction history and emits
    only changed buckets. Refusal and duplicate counters expose these outcomes.
- **Restart rebuild** — on startup the open window of each higher timeframe is
    rebuilt from the persisted `1m` history (excluding the current open minute,
    which the live stream finalizes), so a mid-window restart does not truncate
    that window's bar. The seed reads each row's durable `complete` flag (not a
    write-time heuristic) to decide finality, so a finalized illiquid bar sealed
    with a pre-close write timestamp is correctly seeded.
- **Late corrections wait for durable writes** — the higher-timeframe
    aggregator does not fold an already-finalized minute twice. After the exact
    complete 1m correction commits, the publisher re-derives affected windows
    from durable 1m rows. Pending repair clears only after that synthesized
    output's exact writer acknowledgement. Queue eviction or a failed write
    re-arms bounded retries; an older output acknowledgement cannot clear a
    newer correction or expanded source gate. When the bounded in-memory
    repair queue is full, it evicts the oldest key of a symbol no running
    strategy reads and that is not a Kraken catchup priority symbol, so a feed
    break that voids windows for every symbol cannot push out a strategy's
    windows; with only such protected keys queued, a new unprotected key is
    refused instead. A changed strategy roster reclassifies the queued keys,
    so a window queued before its strategy started becomes protected. The
    in-memory repair queue does
    not survive a hard restart, and exhausted or abandoned work still requires
    an explicit bounded recovery. Each SCD2 version keeps its own knowledge
    timestamp; corrections do not rewrite what an older horizon knew.
- **Historical repairs recheck their sources** — a historical-only repair
    reads its 1m minutes without the candle writer fence, so it keeps the
    identity and payload of every minute it derived from. Its commit takes the
    fence, reads the window's current 1m versions again and writes only if
    they are the same. If a minute was added, removed or revised in between,
    the commit writes nothing and nothing is announced. The repair stays
    pending, and its next attempt derives from the new grid, so a stale
    derivation can never replace a bar rebuilt from newer minutes.
- **Forward-fill (opt-in, default off)** — with `candle_forward_fill` enabled, a
    time-driven flush (every 30s) seals a wall-clock-ended window that no later
    1m arrived to close, and forward-fills empty windows with a flat bar
    (`open = high = low = close = vwap = prior close`, `volume = 0`, `trades = 0`)
    so a thin instrument still yields a contiguous series. It operates only on the
    live region (windows that opened at or after the publisher's live epoch), so
    seeded/restart windows stay owned by the data path, and a late 1m for an
    already-sealed window is excluded from the incremental fold (counted in
    `late_rolls_after_close`). Its durable correction follows the repair path
    above. Enable it ONLY where the warm-up corpus is contiguous at the
    timeframe — 24/7 crypto qualifies; session-based equities (and 24/5 FX without
    verified weekend rows) must leave it off, or the live series would carry bars
    the strategy was never validated on. This is ENFORCED per venue: the global
    `candle_forward_fill` setting is gated by each publisher's
    `_supports_forward_fill()` (only the kraken-spot publisher returns true), so on
    any other venue — or in paper replay — forward-fill is forced OFF with a
    warning even if the flag is set. The flush wall-clock also applies a small
    grace so a just-ended minute is not sealed before the venue can deliver its
    final frame.
- **Feed breaks re-arm the live epoch** — the flush loop is process-scoped, so
    without this it keeps running across a disconnect and carries the pre-gap
    close forward into windows nobody observed, marking them complete. On a
    break the aggregator advances its live epoch, purges the buckets that opened
    before it, and drops the carried close and last-real-window marker. A window
    straddling the gap is therefore MISSING rather than truncated or flat-filled:
    a hole is honest, a fabricated bar is not. Forward-fill resumes on its own
    once a fresh real bar re-seeds the carry, so a break costs only the windows
    it actually spans. Four call sites feed it: stall detection, confirmed
    recovery (which moves the epoch to when data really resumed, closing the
    one-window hole detection alone would leave), the forced WebSocket restart
    (where meaningful time can pass between detection and the actual teardown),
    and the kraken SDK reconnect hook — SDK-internal reconnects never reach the
    liveness watchdog at all, because the socket returns on its own and messages
    resume with no stall ever detected.
    Every one of those four sites ALSO opens a minute-completion feed break, and
    the pairing is not decorative. The two hooks bar different things — the epoch
    governs higher-TF forward-fill, the break window governs 1m completion — and
    the minute bar is a sliding `now + resubscribe_settle`, so an outage longer
    than that window would see the bar set at detection expire before data
    resumed. Re-marking at confirmed recovery is what covers the
    subscription-replay window.
- **Minute completion on the base `1m` plane (opt-in, default off)** — with
    `candle_minute_completion` enabled, a venue whose 1m source is trade-driven and
    whose market never closes (Kraken spot in `trade_built` mode, Kraken futures)
    also emits a flat bar for every minute it observed the venue live and in which
    the instrument did not trade. The bar has the same shape as the forward-fill
    bar above (`open = high = low = close = vwap = prior close`, `volume = 0`,
    `trades = 0`, `complete = true`) and is published and persisted through the
    same synthesized path, so its row carries `source = synthesized`. The
    queryable signature is therefore
    `timeframe = '1m' AND source = 'synthesized' AND trades = 0 AND volume = 0`,
    which needs no schema change — but **all four conjuncts are required**.
    `trades = 0 AND volume = 0` alone is NOT a discriminator: walutomat emits
    every real 1m bar with `volume = 0` and `trades = 0` (a genuine tick-mean
    price, no reported size), so the shorter test reads that venue's whole
    corpus as flat no-trade bars. The `source` clause is what makes the rule
    sound corpus-wide, and `timeframe` is what separates these from the
    higher-TF rollups, which are also `synthesized`.
    Emission is gated on live evidence and every gate is fail-safe
    — no evidence means NO row, never a guessed one:
    - the venue must have been witnessed by inbound public frames continuously
      from just before the minute opened to just after it closed (ticks, trades
      and real candle frames all count; a monotonic "time since last message"
      watermark cannot answer this, so the publisher keeps a small ring of
      per-minute witness spans);
    - no detected reconnect, WS restart or liveness recovery may overlap the
      minute;
    - the symbol's `trade` stream must be live, read from the exchange client's
      subscription-health tracker (never from the symbol mapper, which would name
      pairs the connection never subscribed, and never from the `ticker` channel,
      which a reconnect re-seeds as confirmed wholesale). Live means confirmed,
      not quarantined and not awaiting its replay: when a Spot connection drops,
      the trade streams it carried stop counting as live until the new
      connection's ACK or first frame for each of them, and a dark-recovery
      claim ends a stream's live stretch too;
    - the minute must start at or after the first whole minute of the stream's
      current live stretch, because the minute in which it came back may have
      missed earlier trades; and
    - the symbol must have printed a real bar in its current live stretch (the
      minute it came back counts). The carried close is never seeded from the
      database or carried across a break: reconstructing a flat bar after the
      fact cannot distinguish "nobody traded" from "we were not listening", so
      after a restart or a break an instrument gets no flat bars until it trades
      again.
    A minute that fails any gate is simply absent, and it is never retro-filled —
    the sweep considers only the single minute that has just settled. Refusals are
    counted per reason and surfaced on the feed heartbeat under
    `meta.venue.minute_completion`, so a hole in the plane is explainable rather
    than merely asserted. Two consequences worth planning for: the daily `candles`
    volume on Kraken spot rises roughly five- to sixfold on a table with no
    retention policy, and a higher-TF window whose first or last minute was
    tradeless now opens or closes on the carried price rather than the first or
    last TRADED price (the price is a real prior print, but bars either side of
    the cutover are computed differently). Enabling also widens the higher-TF
    flush grace past the sweep settle, so higher-TF bars publish about 20 s later
    and now include their final minute, which the default 5 s seal could drop as
    late.
- **Full minute grid for Kraken spot higher timeframes** — in `trade_built`
    mode, while minute completion is on, the 1m plane states every tradeless
    minute of a live stream, so a synthesized 5m..1d window closes
    `complete = true` only when every one of its minutes was counted: a real bar
    or a flat bar from a minute in which the symbol's trade stream was live for
    the whole minute. A window that misses a minute is not published; a live one
    is queued for the same full-grid repair from native history as a window lost
    to a feed break, and one rebuilt from the database after a restart goes
    through the seeded-incomplete repair. Either repair, like a late correction,
    rebuilds the bar only from a stored grid that holds every minute of the
    window. Only windows of a product whose minutes the REST history can supply
    are queued. An empty window is never forward-filled in this mode; the empty
    window that has just ended is queued for the same repair while the symbol
    traded within the forward-fill horizon, and older or later empties are not.
    The trade builder forgets a symbol's history on replay. During a Spot
    recovery probe it keeps that history in reserve. Only a timely
    `Already subscribed` reply to the first probe on the same connection,
    for the same symbol and request ID, restores it. A minute closed while
    confirmation is pending is left for native catchup. A new subscription or
    a trade before confirmation starts a fresh stream. The builder withholds
    its first partial minute as it would after a cold start.
    A minute that begins after Kraken's answer to the
    subscription lacks nothing, so the first trade of a pair that was quiet until
    then gets its candle. Kraken's own time in the answer counts, not the local
    clock, and only if the builder is older than the answer. The minute that was open when
    the stream broke is dropped, because it lacks the trades that followed. A trade row
    that fails to parse is handled the same way: its stream stops counting as
    live until their next frame and their open minutes are dropped, so no flat
    and no real bar is published for a minute that may lack the lost trades.
    The rule is per row: each trade row is decoded on its own and only a
    decoded row counts as evidence that its stream is live; one row that fails
    ends its symbol's stretch even beside valid rows of the same symbol, and a
    failed row whose symbol is blank, missing or not a tracked trade stream, or
    a row that is not an object, ends every trade stream's stretch. The
    wall-clock flush task also runs whenever grid mode is active, so a window
    that cannot complete is reported in time even when completion follows the
    wall clock and forward-fill is off.
    Each completion mark seals every window ending at or before its boundary
    in grid mode as well, though nothing is filled, so a window that cannot be
    complete is reported for repair as soon as its minutes are final, not only
    when the symbol trades again; otherwise a symbol that returned late in the
    following window would have its repaired bar stored but never announced.
    Grid mode also needs the flat-bar emitter to be running, so switching minute
    completion on after startup does not turn it on. Without minute completion, and on Kraken futures, the older
    rule stays: a window that opened after the live epoch is trusted and a
    missing minute is read as a minute without trades. The cost is that after a
    restart or a break a symbol's first longer bars stay incomplete until it
    trades again or the repair has the full grid, so more bars are withheld than
    before; the timing of a complete bar does not change, because the flush grace
    already covers the settle of the last minute's flat bar.
- **Completion that follows the consumer (Kraken spot, `trade_built`)** — the
    trade-built producer puts completion marks into the same FIFO queue as its
    bars. Before each minute group that advances its boundary, a mark certifies
    every earlier minute; after each tick, a mark certifies the tick's own
    boundary. With `spot_completion_follows_consumer` on (the default), the
    candle loop handles a mark completely before it takes the next item:
    - it certifies every higher-timeframe window whose end the mark newly
      reaches;
    - it sweeps every minute the mark certifies, one minute at a time;
    - it seals and forward-fills inline at the mark's boundary, with no grace;
    - only then does it record its progress.

    The wall-clock sweep and the periodic flush tick do nothing in this mode,
    so neither gets ahead of a queued real bar.

    The state is `wall`, `waiting` or `progress`. `waiting` moves nothing; it
    is the state at startup and after every break, until a mark of the current
    generation is handled. A mark of an older generation is ignored and
    counted as stale.

    The minute-completion witness keeps 130 minutes, so a consumer up to about
    two hours behind still asserts the minutes it sweeps. Older minutes are
    passed over in one step and counted as `skipped_unswept`.

    The trade-built queue refuses an item instead of evicting a queued bar. The
    next read turns the refusals into a break with the lost minute range and a
    new generation. An overflow, a lag discard
    (`trade_built_max_consumer_lag_seconds`, default off) or a reconnect then:
    - suspends the aggregator, so no window spanning the lost minutes is
      published as complete;
    - forgets every carried close;
    - arms a floor below which a real bar no longer arms a close;
    - asks the native catchup to reconcile.

    A row's `timestamp`, its author, is the time its evidence became final:
    - a 1m bar's acquisition by the producer;
    - a flat bar's certifying mark;
    - for a window, the later of its certification and its newest constituent;
    - a repair's derivation.

    A delayed row therefore never supersedes a version authored strictly later,
    such as a native catchup row or a repair. The heartbeat carries the stream's
    `state`, `completed_through`, `generation`, `queue_depth`, `stale_marks`,
    `consumer_lag_s`, `consumer_lag_max_s` and the producer's health under
    `meta.venue.trade_candles`. Switching the setting off returns to the wall
    clock and to processing-time window authors from the next call.
- **Native-feed replacement (kraken spot)** — kraken spot is the one venue with a
    native higher-TF OHLC feed; synthesizing those timeframes from 1m REPLACES it
    (a deliberate one-mechanism choice — the rolled-up VWAP/trades approximate the
    native bar). The publisher logs a one-time warning naming the replaced
    timeframes so the fidelity tradeoff is not silent.
- **Paper replay** — the paper publisher synthesizes higher timeframes from the
    replayed `1m` history exactly as a live publisher does (so backtest bars match
    forward-test bars and no persisted higher-TF rows are required), but anchors
    the aggregator's live epoch at the REPLAY START rather than wall-clock now — so
    historical windows are trustworthy and emitted instead of being suppressed as
    pre-epoch. Paper does not run the restart seed (the full replay rebuilds every
    window) and never forward-fills (it is not a continuous-corpus live feed).

### Micro-Batch DB Persistence

DB writes are decoupled from the ZMQ publish path via dedicated per-stream
writer tasks. The producer loops (candles, ticks, trades) are ingest-only:
each drains its exchange subscription iterator, publishes to ZMQ, and
enqueues the resulting row onto a bounded per-stream write queue. A
dedicated writer task per stream consumes its queue with a long-lived
database session, accumulating rows and flushing on a size or age
threshold — DB commit latency never blocks the producer loop:

- **Size trigger**: candles flush at 100 rows, ticks/trades at 500 rows
- **Age trigger**: all streams flush after 50 ms since the first batch item
- **Publish-first**: ZMQ delivery happens before DB persistence; subscribers
    receive data without waiting for the database

Thresholds are configurable via `write_buffer_flush_ms`,
`write_buffer_candle_max_rows`, `write_buffer_tick_max_rows`,
and `write_buffer_trade_max_rows` settings (cached at publisher start,
require process restart to change).

The write queues are bounded (20 000 rows for ticks and candles, 400 000 for
trades) with drop-oldest overflow: when a queue is full, the enqueue helper
evicts the oldest queued row to make room for the new one and emits a
rate-limited `WARNING`. This is a persistence backlog, separate from wire
delivery: those rows were already published over ZMQ, although publication
does not prove subscriber receipt. Queue eviction skips their DB persistence.

#### Tick Persistence Telemetry, Loss Containment, and Gap Signalling (#675)

The tick writer separates **delayed writes** from **permanent quote loss** and
reports both with bounded logs and structured heartbeat/status telemetry
(`src/snapper/messaging/publishers/tick_writer_telemetry.py`):

- **Delayed writes (`state="delayed"`):** crossing 80% queue depth (16 000 /
    20 000) or retrying an in-flight batch after a transient database
    disconnect (`_WriterSessionLostError`) records backlog depth, queue age,
    and `delayed_batches_total` without marking quotes lost
    (`quote_history_complete` stays `true`; heartbeat status stays `healthy`).
    Delayed-backlog warnings are capped at one line per 30 s.
- **Permanent quote persistence loss (`state="loss"`):** queue-full drop-oldest
    evictions (`evicted_rows_total`), non-retryable `_flush_tick_batch`
    failures (`flush_dropped_rows_total`), and rows abandoned when a dead
    writer exits before shutdown drain (`shutdown_dropped_rows_total`)
    increment `lost_rows_total`, flip `quote_history_complete` to `false` for
    the remainder of the publisher session, and record
    `oldest_affected_event_at`, `latest_affected_event_at`,
    `affected_instrument_count`, and bounded `top_affected_instruments`
    (top 10 in heartbeats/status, top 5 in logs). Queue-full warnings are
    rate-limited to at most one line per 30 s.
- **Recovery & latency:** each committed flush records
    `last_flush_latency_ms`, `max_flush_latency_ms`, and `TickProbe` writer
    stages (`writer_upsert_call`, `writer_flush_total`). When a clean flush
    drains depth to at or below 25% capacity (`<= 5 000`) with zero tick flush
    errors, one recovery summary is logged (`INFO` after delayed-only backlog;
    `WARNING` after permanent loss), `recovery_count` and `last_recovery_at`
    update, and `state` returns to `"healthy"`.
- **Consumer gap signalling:** every publisher heartbeat carries
    `meta.tick_writer` (also mirrored in `get_status()["tick_writer"]` and
    cached on `strategy._feed_heartbeats[exchange]["tick_writer"]`). While a
    loss episode is active, the heartbeat emits `status="warning"` with
    `meta.degraded_code="tick_persistence_loss"` and `meta.degraded_reason`
    (driving `CriticalSystemErrorRule` automatically and clearing once
    recovered), while `quote_history_complete=false` and the affected
    event-time window remain visible to consumers requiring complete persisted
    quote history.
- **Shutdown safety:** `_stop_tick_pipeline()` races `queue.join()` against
    `_tick_writer_task` so an early writer exit cannot deadlock shutdown,
    draining and accounting any remaining rows under
    `shutdown_dropped_rows_total`.
- **Independent planes & non-recoverability:** Kraken and Walutomat expose no
    historical multi-instrument top-of-book quote backfill endpoint (only
    point-in-time `get_ticker`), so evicted or flush-dropped `ticks` rows are
    permanently lost from PostgreSQL unless captured live from ZMQ
    `market.{exchange}.{instrument}.ticks`. Trade persistence
    (`_trade_write_queue`, reconcilable via Kraken Spot trade history) and
    candle persistence (`_candle_write_queue`, recoverable via Kraken OHLC
    catch-up and synthesized rebuild) are separate pipelines; candle
    completeness must never be inferred from quote persistence alone, nor vice
    versa.

If a writer task's database session is lost mid-flush, the task holds its
unflushed rows, reopens the session with capped exponential backoff (1 s
doubling up to 30 s), and resumes draining — queued and in-flight rows
survive session loss while the process remains alive, subject to queue overflow;
a process crash loses in-memory queue and batch contents.

Candle writers also retain batches after PostgreSQL lock acquisition failures
identified by structured SQLSTATE `55P03`. Recovery preserves exact row identity,
queue acknowledgement debt, and dependent repair gates until commit; row-by-row
fallback retains only the unresolved suffix. Each successful candle commit,
including a fallback row commit, resets the next recovery delay to 1 s. Recovery
logs include the SQLSTATE. Other PostgreSQL error codes keep their existing
dispositions.

On shutdown (launcher cancellation or direct stop), remaining rows are
flushed by the writer drain loops, which keep draining the queue and the
in-flight batch after the running flag goes false until both are empty;
`stop()` joins each queue before awaiting its writer task. The producer
loop's `asyncio.wait` poll still uses a persistent future that is never
cancelled on timeout, preserving the underlying exchange subscription
iterator — the age-based flush itself is driven by the writer task's
batch timer.

Candle flushes that hit an `IntegrityError` (e.g. out-of-order timestamps)
fall back to row-by-row retry, isolating the bad row without losing the
rest of the batch.  The repository `upsert_candles()` contract is unchanged.

A candle flush that the database rolls back only because it lost a race,
a lock timeout (`55P03`), a serialization failure (`40001`) or a deadlock
(`40P01`), keeps its exact batch: the writer reopens its session and
writes the same rows again. A statement cancelled by `statement_timeout`
(`57014`) is kept the same way for up to five consecutive attempts, so a
statement that is always too slow cannot hold the writer forever. Rows the
writer gives up on, after those attempts, on any other error, or as an
integrity skip, and rows a full write queue evicts before the writer reaches
them, are counted in the heartbeat's `meta.candle_rows_lost` and
logged with their SQLSTATE.

A live candle that fails before it reaches the writer, for example on a
statement timeout of its identity read, is counted there too. The history
catch-up, where the venue has one, is asked to refill it, and the candle loop
goes on with the next item. Only five failures in a row, or the failure of a
stream break, end the loop. It then restarts after two seconds with a new
stream, and the bars still waiting in the old one are lost.

Every transaction that takes a lock on `candles` (or on another table the
daily partition cutover locks) that blocks the live candle writer records
when it asked for the lock and when it got it. Once the database has
acknowledged that transaction's commit or rollback, so the commit itself
counts (or the session is closed without either, `outcome=ended`), a wait
or hold of one second or more, the writer's own lock wait,
is logged as `slow candle fence: path=... table=... mode=... outcome=...
held_s=... wait_s=...`, where `path` is the repository method or partition
step that took the lock and `mode` tells a reconciler (`INSTRUMENTS EXCLUSIVE`)
from a writer (`INSTRUMENTS SHARED`). A lock request that fails after waiting that long
is logged too, as `outcome=lock_failed`, because a waiting request already
queues the writer behind it. This names the holder behind a burst of candle
writer lock timeouts. Each line also gives `db_s`, the time from sending each
statement the holder ran after the grant until its cursor returned (driver,
network and database waits included; failed statements and the commit left
out), and their count, `statements`. A hold much longer than `db_s` was spent
between statements while the lock stayed held, in the process or in the
commit. A Kraken candle catch-up attempt
that times out names the step it stalled in, `phase=resolve`, `fetch` (REST
history through the egress pool), `read` or `commit` (writes under the fence),
and `phase_s`, how long that step had run.

**Per-instrument PostgreSQL candle locks.** Every PostgreSQL
transaction that writes to `candles`, or reads `candles` under the writer fence
to decide a write, acquires locks in one global order: first the table lock on
`public.candles`, and then transaction-scoped advisory locks in namespace `673`
(`snapper.data.candle_instrument_locks`) for every touched instrument in
ascending signed 32-bit CRC-32 order. Valid UUID strings are normalised to
canonical lowercase hyphenated form before hashing so different spellings of
the same PostgreSQL `UUID` map to the same key.

- Every path takes `ROW EXCLUSIVE` on `public.candles`. That mode doesn't
  conflict with itself; it only keeps partition steps out.
- Writers take their instrument advisory locks **shared**
  (`pg_advisory_xact_lock_shared`), so live writers and additive inserts do not
  block each other on the same or different instruments.
- Reconcilers take their instrument advisory locks **exclusive**
  (`pg_advisory_xact_lock`), so they stop only writers of the same
  instruments.
- A shared set of more than 128 instruments, such as the canonical identity
  snapshot a publisher reads at start, takes one wide key (namespace `672`)
  shared in place of its instrument keys, so it uses one entry of PostgreSQL's
  shared lock table. Reconcilers take the wide key exclusive before their
  instrument keys. They therefore run one at a time, a wide read waits for any
  reconciler, and a write batch of more than 128 instruments, such as a bulk
  load, makes every reconciler wait.
- Budgeted callers share a single `1000 ms` total wait budget across all
  instrument keys in the statement (clamped to any tighter session
  `lock_timeout`, restoring the prior `lock_timeout` on return, and raising
  `lock_not_available` / `55P03` on expiry). Maintenance writers that wait
  without a lock-timeout bound (`supersede_current_candles` and
  `delete_exported_closed_candles`) explicitly take `LOCK TABLE public.candles
  IN ROW EXCLUSIVE MODE` first and then unbudgeted shared advisory locks, so
  they preserve both their wait semantics and the global table-before-advisory
  order.
- Partition cutover steps (`daily_partitions`) keep `ACCESS EXCLUSIVE` on
  `public.candles`, which still conflicts with every writer's `ROW EXCLUSIVE`
  table lock.
- **Mixed versions:** releases before this change took `SHARE ROW EXCLUSIVE` on
  the table for reconcilers, with the same instrument locks after it. Both
  versions exclude each other on the same instrument, so they can run side by
  side during a restart or a rollback. A release without the instrument locks
  must not write candles next to this one.

| Repository operation / scheduled path | Table lock | Advisory lock mode | Wait budget |
| --- | --- | --- | --- |
| `upsert_candles` (live feed writers) | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `get_canonical_candle_public_id` (fenced identity read) | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `get_canonical_candle_public_ids` (fenced window snapshot) | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `insert_missing_native_candles` | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `insert_missing_calculated_candles` | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `insert_missing_synthesized_candles` | `ROW EXCLUSIVE` | shared | budgeted (1 s) |
| `insert_missing_candles` (catchup) | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `correct_false_zero_candles` (repair) | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `rebuild_synthesized_candles` | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `upsert_historical_synthesized_candles` | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `commit_repaired_synthesized_candle` | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `void_candle_versions` | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `observe_candle_void` (fenced read) | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `restore_candle_archive_batch` (archiver restore) | `ROW EXCLUSIVE` | exclusive | budgeted (1 s) |
| `supersede_current_candles` | `ROW EXCLUSIVE` | shared | unbudgeted |
| `delete_exported_closed_candles` (archiver prune) | `ROW EXCLUSIVE` | shared | unbudgeted |
| `daily_partitions` attach / detach / cutover | `ACCESS EXCLUSIVE` | none | step timeout |

Per-stream flush error counters (`_flush_errors`) drive the heartbeat
`status` field: `"warning"` if any stream has errors, `"healthy"` otherwise.
Counters reset to zero on the next successful flush of that same stream.

A feed heartbeat also carries whatever venue-specific health its publisher
contributes through `_venue_feed_health()` (base: nothing). The venue's keys
are nested under `meta.venue` — never merged flat — so no venue contribution
can shadow the standard `symbols`, `symbol_count` or `running` keys; the key
is omitted entirely when a publisher contributes nothing. Its degraded flag
escalates `status` to `"warning"` alongside the flush-error condition.

Walutomat uses it for the fail-closed mark refusals:

- `meta.venue.refused_marks` — symbols whose top-of-book quote is currently
    unusable, or which have vanished from the venue payload altogether (an
    absent pair produces the same frozen mark and the same candle hole as an
    unusable book, so it is latched the same way).
- `meta.venue.refused_mark_counts` — cumulative refused-poll count per symbol,
    never reset on recovery.
- `meta.venue.refused_mark_seconds` — how long each currently-refused symbol
    has been *continuously* refused.
- `meta.venue.refused_mark_fractions` — the refused share of each symbol's
    polls over a one-hour rolling window, published only for symbols with at
    least 60 polls in the window and at least one refusal among them.

The feed degrades to `"warning"` when either escalation rule fires: a symbol
refused continuously for `WALUTOMAT_REFUSAL_WARNING_SECONDS` (600 s = 60
consecutive refused polls at the default 10 s cadence), or a symbol whose
windowed refusal fraction exceeds `WALUTOMAT_REFUSAL_FRACTION_CEILING` (0.5).
The second rule exists because recovery pops the streak clock, so a book that
is unusable on almost every poll but flickers usable once in a while would
never satisfy the first. Neither bound is measured — no distribution of
refusal durations exists yet — so both are conservative operational choices to
be revisited against real `refused_mark_seconds` history. Note that the bound
is about *refusal* duration, not about tick cadence: the refusal latch clears
on the first usable poll and per-symbol lag is refreshed before tick
deduplication, so a healthy pair with an unchanged book is refusal-free and
lag-fresh at every poll no matter how long it goes without emitting a tick.

Transition logs (`mark refused` / `mark recovered`) are rate-limited to one
line per kind per symbol per 5 minutes, with the suppressed count carried on
the next line that gets through. Without that bound a flapping pair emits
thousands of lines a day on its own.

All of this exists because fail-closed is fail-STALE on the ticker plane: it
applies no age gate, so a chronically refused pair keeps serving its frozen
last-good mark.

**Restart semantics.** The refusal counts, the continuous-refusal clock, the
rolling poll window and the notifier's own "3 consecutive WARNING heartbeats
in 10 minutes" window are all in-memory, and every feed publisher runs under
`restart_policy=ALWAYS`. Two consequences follow. A publisher restart cadence
shorter than the 600 s escalation bound means a chronic refusal is never
visible long enough to escalate — the clock restarts from zero on every
respawn. And during incident review, post-restart counts describe only the
current process lifetime, so they understate a days-long condition. The
durable signal is the candle plane: a refused pair writes no bar, so the holes
persist in the database across every restart and are the record to reconcile
against when the in-memory counters disagree with the operator's memory.

`lag_ms` is the worst lag across the union of the concrete subscribed symbols
and every symbol that has been seeded or has ever delivered. Every subscribed
symbol is seeded into `_last_data_timestamps` at subscribe time, so a symbol
that has never delivered reports the time since subscription; a symbol that
delivered and then went dark reports its real growing lag. Without both halves
such a symbol fell back to the FEED-level dark interval, which is near zero
whenever the venue's other symbols are healthy — a permanently dark pair read
as fresh forever after every restart.

The subscribe-all sentinel `"*"` is never a key in per-symbol state: it is a
request, never a delivery key. A publisher that forwards it verbatim instead
resolves it to concrete symbols at seed time through
`_wildcard_symbol_universe()` (Walutomat: the connected client's pair list),
so never-delivered pairs are seeded too. The base implementation resolves
nothing, which keeps Kraken spot's ~1900-symbol wildcard on the feed-level
fallback — expanding it would let one dark low-volume pair pin the whole feed
to a degraded lag reading.

Where a venue caps symbols per connection, the cap is applied to the
publisher's own symbol list, so the heartbeat's `symbols` / `symbol_count` and
the lag loop describe the same set. The truncated tail is never subscribed and
never delivers; it is reported at start as a `WARNING` advising multiple
instances rather than carried in the heartbeat as a permanently stale
subscription that does not exist.

## Order Executor

Service executing orders:

```bash
snapper executor -e kraken
```

Executor:

1.  Subscribes to `orders.commands.{exchange}.{instrument}.submit`,
    `.cancel`, and `.replace` topics, plus `system.symbol_aliases` and
    `system.settings`
2.  Receives `OrderRequestData` and `OrderCancelData` from the durable
    trade outbox, and accepts direct `OrderReplaceData` command frames
    from compatible publishers
3.  Executes order via exchange API
4.  Persists `VenueEvent` rows for accepted (`order_accepted`), fill
    (`fill_observed`), terminal (`order_terminal`), rejected
    (`order_rejected`), ambiguous-submit (`order_submit_unknown`),
    breaker-open (`order_breaker_open`), and interlock-blocked
    (`order_interlock_blocked`) observations. An order's `order_terminal`
    is recorded once: the venue stream, a venue-confirmed requested cancel
    and the reconciliation retry all write it through one serialised
    repository insert. If a later report raises the cumulative fill for
    the same venue order, shard and wallet, the writer appends an
    `order_terminal_quantity` observation. This preserves the original
    terminal time and lets recovery see the higher quantity. Replaying
    the observation advances the watermark without booking a fill or
    closing a newer order. A Futures fill that Kraken reported but that isn't
    booked yet is kept as `order_fill_reported` once the end of the order is
    confirmed. Only a restart reads it, so the order stays open until that
    fill is booked or a final quantity is known. Positions, commands and order guards ignore it.
    A confirmed cancel never turns into `REJECTED`.
    If the write fails, the next reconciliation cycle retries it from a
    bounded queue.
5.  Publishes `ExecutionData`, `OrderData`, or lightweight `OrderEventData`

For a tracked, venue-confirmed requested cancel, the executor keeps the
order tracked until it has recorded `order_terminal` and updated the `Order`
row to `CANCELED` unless the venue already confirmed an expiry. The first
terminal status remains authoritative when later reports increase the
filled quantity. A hold leaves the row active for startup recovery, which
uses the durable command's shard when recording a recovered terminal.
Reconciliation retries held evidence. For exchanges that recheck disappeared
orders, this also retries the row update, including when terminal evidence
was already recorded. Before observing native inventory, Kraken Futures
reconciliation retries locally retained cancel confirmations and stream
terminals whose evidence was recorded. On startup, before the private
stream starts, it restores confirmed terminals from durable events.
Recovery accepts both core stop types (`stop`, `stop_limit`) and their
legacy venue spellings (`stop-loss`, `stop-loss-limit`). A venue type
without a core equivalent, or an unknown side, fails closed: the order is
not rebuilt, the executor logs one CRITICAL naming it, and the heartbeat
reports `order recovery needs review` until the executor restarts. Such an
order is never retried, so reconcile its fills and position manually.
Other failures are retried on the next reconciliation or inventory cycle,
on spot and Futures alike. The first failure logs a traceback and later
ones a single warning, and the heartbeat reports
`order recovery retries pending`. If the startup query fails, Futures
retries it on the next inventory cycle. After a successful query, only
failed startup identities still present in the latest active rows qualify
for another attempt. The executor holds the order's fill lock across replay
and terminal handling. A failed replay removes its own registration and
forgets the exec ids it marked as seen, so the retry republishes them under
their original ids. A cancel result waiting on that lock is recorded and
published without tracking, and the retry reads it back. A settled order
leaves the retry set. Inventory absence alone cannot establish terminal
status.
The executor publishes `CANCELLED` on the cancel-result topic. A held
requested cancel logs one G3-C WARN per episode, including when the executor
has no tracked order for that cancel. For both requested and stream cancels,
if an order has a database row and the exchange client lacks a repository or
tracker, the executor logs one ERROR naming the order and stops automatic
terminal-row update retries for that order. Reconciliation still checks orders
missing from the open-order snapshot and publishes any trailing fills it finds.
If the stream path already sent a terminal notification, re-entry skips that
publish. The row stays active for recovery after the configuration is repaired
and the executor restarts.

For live orders outside the one-shot journal, `cancelled` and `expired`
events can include `cumulative_filled_quantity` in venue units. Deploy
readers before live executors because readers validate the payload strictly.
The executor uses the highest quantity reported by REST or the stream.
Kraken Futures reads back the order when a cancel reply lacks order details.
If that read fails, the executor follows the ambiguous-cancel path.
The 60-second submission timeout leaves the dispatch shard and full wallet
available to identify the owner of a resting order. A positive terminal
blocks sizing until the engine books the reported quantity and reviews it
for 60 seconds. If the quantity is already booked, review begins immediately.
The event carries no source count, so the trader also waits this interval
when both sources have already reported. A zero or missing quantity alone
does not start a sizing guard.
A strategy signal that arrives while a sizing guard is active is dropped, not
deferred. Plans and commands do not use this guard.

After 420 seconds the engine logs an error and releases the sizing guard, even
though its position may lack the missing fill. The durable order resolution
guard is separate and has no timer. While it holds the order, new exposure on
that wallet, exchange and instrument is still refused, and exits stay allowed.

The first positive report starts a single 420-second budget per order in
each process. Booking, review and any subsequent increase share that budget.
For example, a fill booked after 410 seconds leaves ten seconds for review.
A duplicate does not extend review. After release, the trader remembers
the shard, wallet and reported quantity for up to 420 seconds in its bounded
retired-order index. Late fills still reach the owner. A higher cumulative
can block sizing again only for the time left in the original budget.

The executor withholds the terminal while the venue reports more than it has
booked. The order stays tracked and its row stays active, with no time limit.
Reconciliation fetches the missing fill, books it, and then records the
terminal and publishes `cancelled` or `expired` with the final quantity. If the
fill cannot be proven, the executor logs an error and keeps holding the order.

A cancel reply that does not prove the final quantity is different. The
executor records the terminal without a quantity and publishes `CANCELLED` at
once, but keeps a live order tracked for 60 seconds, because the last trade
can arrive after the reply. The review ends early when the private stream
proves the final quantity. A reported fill that is not booked yet also ends
the wait, and reconciliation acts on it. Once the interval has passed,
reconciliation reads the venue order before it closes the row. The order stays
tracked while the venue does not call it final or reports a fill that is not
booked yet. If the read fails, reconciliation retries it until seven minutes
after the cancel, and then closes the order on the confirmed cancel. Kraken
Futures is not retried, because it reports a closed order's status only for a
few seconds. If the database update
fails, the review stays due and reconciliation retries it. One-shot orders are
not reviewed, because their journal reads the venue itself.

Recovery uses the highest recorded terminal quantity for the same client
order, shard and wallet. Venue IDs must agree when both are present. A lower
or unavailable venue snapshot cannot erase that evidence. A terminal recorded
without a quantity stays unproven after a restart, so the review starts again.
A cancellation frame from a polling venue such as Walutomat does not count as
private stream confirmation.

The executor also keeps the 256 most recently closed live terminals. A REST
cancel result or a stream terminal that arrives after cleanup with a higher
quantity restores the route and reopens the row as `OPEN`, so its trailing
fill is booked instead of being dropped as an orphan. Recovery in both
processes picks that row up again.
Both handlers discard stale work if another order has taken the client ID.

An untracked cancel or an id-less fill discarded as a duplicate can leave
the engine waiting the full 420 seconds. The engine logs an error on
timeout. Check the position against venue fill history before relying on
its accuracy.

Before the venue order-placement call, each submit passes the pre-placement
safety checks. The duplicate-submit guard drops outbox replays of an
already-evidenced `client_order_id`, checking the live pending entry, the
unhealed-accept queue, and the durable `has_order_submit_evidence` probe
(which excludes `order_rejected` rows so a legitimate retry after a
definitive reject still flows). A failed durable probe is fail-closed — the
command is dropped as if duplicate — and dropped duplicates publish nothing,
with two exceptions: a replay whose durable evidence includes
`order_breaker_open` or `order_interlock_blocked` reruns that terminal
disposition described below instead of dropping silently, so an executor
crash mid-disposition cannot leave the engine's intent held forever. The
staleness gate then handles commands older than the dispatch TTL
(`TRADE_COMMAND_DISPATCH_TTL_S`, default 30 s,
measured from the published frame's `signaled_at`, which the outbox derives
from the durable trade-command row's `created_at`) with venue-truth-backed
outcomes: a single client-id lookup runs first; an order found on the venue is
adopted as accepted, an unverifiable venue (lookup unsupported or unreachable)
makes the frame drop silently, and only a verified absence publishes
`rejected` and records an `order_rejected` venue event — the durable row is
written only after a confirmed publish, so a failed publish leaves the command
for the reconciliation loop to release durably. A live Kraken command whose
send was never claimed skips the lookup: the executor closes its wallet
reservation, publishes `rejected` and records `order_rejected` even while Kraken
is unreachable. Each reconciliation cycle does the same for such commands that
no frame resolves.

When a submit fails ambiguously (the order may exist on the venue), the
executor never fabricates a rejection. It parks the pending entry and
verifies venue truth by client id via `find_order_by_client_id`: a found
order is adopted as accepted, while a definitive rejection requires two
consecutive authoritative not-found answers — a lookup that could not be
checked never counts as the venue saying no. If verification cannot
resolve, the executor publishes `OrderData` on
`orders.events.{exchange}.{instrument}.unknown` (non-terminal; the engine
holds its in-flight guard) and the reconciliation loop re-verifies parked
entries each cycle until the order resolves to accepted or rejected.

An adopted order gets its `orders` row before its acceptance is published,
because only an answered submit writes that row by itself. The row starts as
open even if the order has already ended, and the booked fill or the end of
the order closes it. A fill can also be reported before the venue has answered
the submit. The executor keeps such early reports for five seconds, or for two
minutes while any submit waits for its venue order id. Once the order has its
id, its reports stay until they are booked. A report that was dropped is
booked later from the order's totals, without its own trade id and without the
venue's list of fees.

When a cancel fails ambiguously (for example after an unconfirmed venue
redirect raising `AmbiguousOrderCancelError`), the executor reads back
the order via `get_order` and finalizes `CANCELLED` only when the venue
confirms `CANCELED`. Otherwise it retains correlation and publishes
lightweight `OrderEventData` (`event="unknown"`, preserving cancel/order
attribution and the read-back diagnostic `reason`) on
`orders.events.{exchange}.{instrument}.unknown`, which triggers the
safety-critical `order_unknown` alert under its own cancel dedup key
(`order_unknown.cancel.<order_ref>`) so operators are paged even if an
earlier ambiguous-submit alert fired within the 300 s window.

A submit refused because the venue circuit breaker is open gets a distinct
disposition instead of a fabricated venue rejection: the executor records a
durable `order_breaker_open` venue event (counted as duplicate-submit
evidence, so a late redispatch of the same command never resubmits), marks
the durable command FAILED, and only then publishes `rejected` with
`reason="circuit_breaker_open"` in the `OrderData` payload — subscribers
can distinguish the local infrastructure refusal from a venue rejection.
If any step fails, the pending entry is parked and the reconciliation loop
reruns the sequence; the engine releases its in-flight intent only on the
confirmed publish.

A live-trading interlock gates every non-paper submit before the venue
order-placement call (`snapper.messaging.executors.base`). The discriminator is the
executor's own venue — never the caller-supplied `order.mode`, which a
client could forge — so paper venues always pass. For any other venue the
`live_trading_mode` DB setting is read **fresh per submit** (deliberately
bypassing the ZMQ-refreshed settings cache, so a lost `system.settings`
broadcast cannot leave a stale kill-switch): only `enabled` proceeds,
while `halted`, `reduce_only` (which blocks like `halted` today), and a
missing or unreadable value (surfaced as `live_trading_mode_unavailable`)
all fail closed. After a missing or unreadable value the executor holds the
order and publishes nothing, because no operator chose to block it. A block by
`halted` or `reduce_only` runs a distinct disposition mirroring the
breaker-open path — a durable `order_interlock_blocked` venue event
(counted as duplicate-submit evidence; a redispatch reruns this terminal
disposition instead of reaching order placement), the
durable command CASed to FAILED, and only then a published `rejected` — so
a replayed frame can never execute after the mode later flips to
`enabled`. If any step fails the entry is parked for the reconciliation
loop to rerun.

Fills arrive on the venue's private execution WebSocket stream. A
supervisor task owns the stream's lifecycle: any termination — SDK
reconnect-budget exhaustion during an outage, a raised error, even a
clean generator return — counts as death and triggers a respawn with
capped jittered backoff (1 s doubling to 60 s; a stream that survived
5 minutes resets the backoff), so a dead stream can no longer leave
fills permanently dark while the process keeps reporting healthy.
Before each respawn the supervisor runs a best-effort reconciliation
pass that heals the dark-window fill gap first, and the resubscribe is
idempotent: both Kraken clients suppress subscribe-time snapshots (spot
requests `snap_orders`/`snap_trades` as explicit false, futures drops
`fills_snapshot` frames), so neither a respawn nor an in-budget SDK
reconnect that replays the cached subscription can re-deliver
already-booked fills. Venues without WebSocket executions skip the
stream entirely; the periodic reconciliation loop is their only fill
source.

Fill booking is atomic per order: a lock on the pending entry
serializes the dedupe gate, delta computation, durable `fill_observed`
write, execution publish, watermark advances, and lifecycle removal
across the live stream task, reconciliation correctives, and cancel
handling. Duplicates are dropped via an exec-id LRU plus a
cumulative-monotonic guard; the committed cumulative advances only
after a successful publish, so a fill whose publish failed is absorbed
by the venue's redelivery or by the next fill's cumulative-anchored
delta and published deltas always sum to venue truth.

Failed `VenueEvent` persistence is fail-closed on the fill path: the
`fill_observed` write precedes the execution publish, and a write failure
aborts the publish. The accepted path differs because the order is already
live on the venue: the `accepted` status is published anyway, the failed
`order_accepted` write is parked in `_unhealed_accept_events`, and the
reconciliation loop retries the durable write each cycle until it heals.

Replace commands are parsed and wallet-scoped like submit/cancel commands, but
no exchange client implements atomic replace today; the executor logs the
request and publishes a lightweight `OrderEventData(event="rejected")` on
`orders.events.{exchange}.{instrument}.rejected` so callers can use an
explicit cancel + new-order workflow.

The trade runtime subscribes to `orders.events.*` to keep `TradeService`
in sync during normal operation. `VenueEvent` rows are used as
the durable recovery and reconciliation backbone. At startup the
executor recovers open orders from those rows and the `executions` log
(rows exist only for successfully published fills):
recorded-but-unpublished fills are republished under their original
exec ids (every consumer dedupes by exec id; an order whose published
fills cannot be proven by exec id is blocked instead, see
docs/operations.md → Blocked fill recovery), and the remaining
venue-ahead gap is emitted as corrective fills with deterministic
synthetic ids — fills that landed while the executor was down are
projected instead of being silently re-baselined away (see
docs/operations.md → Recovery-time corrective fills). Corrective fills
carry real venue fees: the venue's cumulative commission is tracked per
fee currency against what was already published, and each corrective's
`fee`/`fee_asset` carries exactly the not-yet-attributed remainder, so
per-fill live fees are never re-charged. A corrective emits fee-less only
when the venue exposes no usable fee source, or after the bounded
deferral for a transiently unavailable source expires with a CRITICAL
log.

Because parked entries are in-memory, the executor's reconciliation loop
also closes restart gaps against venue truth: open venue orders carrying
our client order ids but missing from pending state are adopted under the
original request rebuilt from the durable command row, and dispatched
commands with no resolving venue evidence are verified by client id — a
found order is adopted, while repeated authoritative absence (only with
the dispatch TTL enabled, and bounded by an age cutoff) publishes
`rejected`. Adoption-shaped `accepted` events carry `reason="adopted"` in
the `OrderData` payload — the engine uses it to re-arm its in-flight
guard for the adopted order — and a failed adoption publish is parked
and retried by the reconciliation loop until it lands. Subscribers may
therefore see `accepted` or `rejected` events for orders the current
executor process never submitted.

`PlanExecutorService` (see docs/architecture.md → Execution Plans) also
subscribes to `orders.events.` and `market.` on the broker XPUB, routes
`ExecutionData` → fill propagation, `OrderData` → plan status
transitions, and `TickData` → evaluator dispatch. Plan cancels flow
through the same `TradeCommand` outbox as submits, with
`command_type="cancel"` branching `_outbox_publish` to emit
`OrderCancelData` on `orders.commands.{exchange}.{instrument}.cancel`.

## ZMQ-WebSocket Bridge

Bridge between ZMQ and WebSocket clients (browser and iOS):

```mermaid
flowchart TB
    XPUB["ZMQ XPUB"] --> Bridge["ZmqWebSocketBridgeService"]
    Bridge -->|subscribe/unsubscribe| Manager["WebSocketConnectionManager"]
    Manager --> Clients["WebSocket Clients<br/>Browser + iOS"]
```

Bridge automatically:

- Subscribes to ZMQ topics when WebSocket client subscribes
- Validates each inbound ZMQ message as JSON and runs `GapDetector.check()` before forwarding
- Drops messages with malformed JSON (logged as `WARNING`; counted in `invalid_messages` per topic)
- Applies per-frame scope filters for `ai_reviews.*`, `orders.events.*`,
  `portfolio.accounts.*`, and `alerts.*`; account invalidations require the
  exact typed schema, a UUID7 wallet topic, and topic-payload wallet equality,
  while every malformed scoped frame fails closed before fan-out
- Forwards messages via `_forward_to_clients` with per-subscription backpressure
- Throttles forwarding per subscriber with the matching `TOPIC_REGISTRY`
  interval; account invalidations use a 500 ms per-wallet window with one
  trailing delivery of the newest suppressed frame
- Drops market data when a client exceeds `MAX_PENDING_MESSAGES_MARKET` (100)
- Disconnects slow clients on trade topics when exceeding `MAX_PENDING_MESSAGES_TRADE` (1000)
- Unsubscribes when last client disconnects
- Records control events (subscribe errors, client disconnects) to the `control` table

## Gap Detection

`GapDetector` tracks `session_id` and `sequence_id` partitioned by the
tuple `(received_topic, wallet_public_id)` — wallet scoping avoids
false gaps when interleaved per-wallet streams share a topic — and emits
log messages when it finds sequence gaps or producer session resets.

```python
from snapper.messaging.infrastructure.gap_detector import GapDetector

detector = GapDetector()
detector.check(received_topic, session_id, sequence_id, wallet_public_id=wallet_public_id)
```

Rules:

- Messages without provenance (`session_id == ""` or `sequence_id == 0`) are **rejected**
  with a `WARNING` log and a `rejected_unstamped` counter increment. This makes unstamped
  traffic observable rather than silently passing through.
- First message on a `(topic, wallet_public_id)` stream: sets baseline. If
  `sequence_id > 1` the subscriber joined mid-stream (logged `INFO`).
- Same `(topic, wallet_public_id)` stream, new `session_id`: producer restarted
  (logged `INFO`, counter resets).
- In-order message (`sequence_id == expected`): accepted silently.
- Gap (`sequence_id > expected`): logs `WARNING` with the missing range, then advances.
- Duplicate / reorder (`sequence_id < expected`): logs `DEBUG`, state unchanged.

`GapDetector.check()` returns `True` when the message carries valid provenance and was
processed, `False` when rejected as unstamped.

`GapDetector` is wired into the ZMQ-WebSocket bridge and into subscriber loops inside the
executor, trade runtime coordinator, and strategy `_listen_loop()`.

## Message Logger

Debug tool for monitoring ZMQ traffic:

```bash
snapper zmq-logger --payload --audit-file logs/zmq.jsonl
```

Logs all messages passing through the broker.

## Configuration

Endpoints in `.env`:

```bash
ZMQ_BROKER_XSUB=tcp://127.0.0.1:7500
ZMQ_BROKER_XPUB=tcp://127.0.0.1:7501
```

## Throttling

TopicSchema defines throttling per topic:

```python
TopicSchema(
    pattern="market.",
    category="market",
    throttle_ms=100,  # Max 10 msg/s
)
```

## Message Validation

ValidatedPublisher and ValidatedSubscriber validate **topic strings**, not
message payloads.  `ValidatedPublisher.send_multipart()` calls
`validate_topic()` before sending; `ValidatedSubscriber.subscribe()` calls
`validate_subscription_pattern()` before subscribing.  Both raise
`TopicValidationError` on invalid topics.

## High Water Mark (HWM) Policy

ZMQ sockets use explicit high water marks via `apply_hwm()` from
`validated_socket.py` to configure queue depth. Finite PUB/SUB queues may
still drop messages under pressure, and a successful send is not a subscriber
acknowledgement. Order-flow sockets use an unlimited local HWM, but the
broker remains finite:

| Tier | Constant | Value | Used by |
| ---- | -------- | ----- | ------- |
| Order flow | `HWM_ORDER_FLOW` | 0 (unlimited) | Executors, trade runtime coordinator |
| Broker | `HWM_BROKER` | 50 000 | XSUB (rcvhwm), XPUB (sndhwm) |
| Market data | `HWM_MARKET_DATA` | 20 000 | Publishers, strategies, bridge, settings, symbol updaters |
| Audit | `HWM_AUDIT` | 10 000 | Message logger |

`apply_hwm()` must be called **before** `connect()` or `bind()`.

## Retry and Resilience

Sockets automatically:

- Reconnect on connection loss
- Queue messages subject to socket connection/subscription state and HWM;
    disconnected or slow subscribers can miss publications
- LINGER=0 on close (discard pending)
- HWM applied before connect/bind (see above)

## Topic Derivation

`topic_for_message()` in `snapper.messaging.topics.builders` derives the canonical ZMQ
topic from a typed Data class. Producers typically call it before
`MessagePublisher.send()`.

```python
from snapper.messaging.topics.builders import topic_for_message

topic = topic_for_message(candle_data)
await publisher.send(topic, candle_data)
```

Paper market data topics include a `source_exchange` segment that is not carried in the
payload, so they must always be published with an explicit topic override.

## WebSocket Message Provenance

All WebSocket protocol messages (authentication, subscription management, ping/pong,
errors) inherit directly from `StrictDataSchema`, so they carry the same provenance
fields as ZMQ data payloads: `public_id`, `session_id`, `sequence_id`, and `timestamp`.
Every payload item in the system — whether it flows over ZMQ, REST, or WebSocket — has
a uniform provenance envelope.

## Audit Tables: Control and Telemetry

Two destination tables provide always-available observability for non-domain traffic:

- **control** — Always-on audit for commands, authentication events, subscribe/unsubscribe
    messages, and REST mutation requests. Recording is wired in three places:

    - **WS handlers** — `_record_ws_control()` records auth, subscribe, unsubscribe,
      and error events with `transport="ws"`. Client causation linkage is extracted
      from inbound messages via `_extract_client_provenance()` and stored as
      `client_session_id` and `client_public_id` on the control row.
    - **REST middleware** — `ClientProvenanceMiddleware._record_control()` records
      every mutation (`POST` / `PUT` / `DELETE` / `PATCH` per
      `_MUTATION_METHODS`) with `transport="rest"`, redacted payload,
      outcome (`ok`/`error`/`exception`), and server-side provenance.
    - **ZMQ bridge** — `_record_bridge_control()` records subscribe errors and
      client disconnects with `transport="zmq"`.

    The REST middleware performs its control write in a `finally` block so mutations
    are recorded even when the handler raises; the WS dispatch loop records
    success/error outcomes inline and records an `exception` outcome from its
    top-level exception handler; the bridge records at its explicit
    error/disconnect sites. The write is non-blocking: any DB failure is logged and
    swallowed so the response already sent to the client is never invalidated.

- **telemetry** — Toggleable high-volume table for pings, heartbeats, pongs, and
    GET read requests. Recording is gated by the `TELEMETRY_RECORDING_ENABLED`
    environment variable (default `false`). When disabled, `SequenceTracker`
    counters still increment — only the DB write is skipped. Recording is wired in:

    - **WS handlers** — `_record_ws_telemetry()` records ping/pong/heartbeat events
    - **REST middleware** — `_record_telemetry()` records GET reads (health, status,
      entity endpoints)

Audit persistence is best-effort: write exceptions are logged and swallowed.
REST middleware awaits its write after the application response has been sent;
WS and bridge call sites may also await writes, so this is not a guarantee of
zero latency or background-only persistence.

## Best Practices

1. **One broker per system** — All components connect to the same broker
2. **Topic hierarchy** — Use hierarchy for prefix filtering (`market.kraken.`); wildcard `*` subscriptions are rejected
3. **Data types** — Always use typed Data classes from `messaging.schemas.data`
4. **Provenance** — Use `MessagePublisher` (not `ValidatedPublisher` directly) so every
   message carries `session_id` and `sequence_id` for gap detection
5. **One `SequenceTracker` per component** — Create it once at `start()` and share across
   all publisher instances; restart creates a new session
6. **Heartbeats** — Keep component-specific heartbeat cadences small and regular
7. **Graceful shutdown** — Close sockets with LINGER=0
