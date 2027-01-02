# Architecture

Snapper is a trading platform built with a layered architecture
using asynchronous processing and ZeroMQ messaging.

The trading path is facts-canonical: `Order` and `Execution` are the
canonical business facts, while `Position`, cash, and equity are
derived projections that can be rebuilt from facts plus checkpoints.

## System Layers

```mermaid
flowchart TB
    subgraph Presentation["Presentation Layer"]
        P1["Dashboard React + FastAPI REST/WebSocket"]
    end

    subgraph Application["Application Layer"]
        A1["Strategies, Trade Runtime, Trade Services, Process Manager"]
    end

    subgraph Infrastructure["Infrastructure Layer"]
        I1["ZMQ Messaging, Exchange Clients, Data Providers"]
    end

    subgraph Data["Data Layer"]
        D1["SQLAlchemy ORM, Alembic Migrations, Repository"]
    end

    Presentation --> Application
    Application --> Infrastructure
    Infrastructure --> Data
```

## Components

### Core (`src/snapper/core/`)

Fundamental types and aliases used throughout the application:

- `TradeSide` — Trade direction (`buy`, `sell`)
- `OrderType` — Order type (`market`, `limit`, `stop`, `stop_limit`)
- `OrderStatus` — Order status in lifecycle
- `ExecutionMode` — Execution mode (`live`, `paper`)
- `OrderExchange` — Order-capable exchanges (`paper`, `kraken`, `kraken_futures`, `walutomat`)

### Config (`src/snapper/config/`)

Two-layer configuration:

1.  **Bootstrap Settings** (`bootstrap.py`)

    Settings from environment variables required before database connection:

    - Database URL
    - Deployment environment (`SNAPPER_ENV`)
    - Master password for encryption
    - HTTP and ZMQ server endpoints

2.  **App Settings** (`app.py`)

    Settings from database (encrypted):

    - Exchange API keys
    - Trading parameters
    - Authentication configuration

    Production-like `SNAPPER_ENV` values (`production`, `prod`,
    `staging`) fail fast on a placeholder secret: bootstrap refuses the
    default `MASTER_PASSWORD` at load time. It is the only provisioned
    secret — the JWT and CSRF signing keys are derived from it via the
    single derivation site (`infrastructure/security/kdf.py`), so a
    placeholder master can never silently sign production tokens.

### Data (`src/snapper/data/`)

Persistence layer with SQLAlchemy:

- **ORM Models** (`models.py`):

    - `Instrument` — Financial instruments (natural key: symbol_public_id + exchange).
        `Instrument.public_id` is the stable identity used by fact tables (orders,
        executions, positions, signals, candles). The versioned business attributes
        `symbol_public_id` and `exchange` are resolved via `ensure_instrument()`
    - `Candle` — OHLCV candles
    - `Trade` — Transactions
    - `Order` — Canonical order lifecycle facts (includes `mode`: `"live"` or `"paper"`)
    - `Execution` — Canonical confirmed fills
    - `Position` — Derived position projection (includes `mode`: `"live"` or `"paper"`)
    - `TradeCommand` — Durable trade intent written by the engine before execution
    - `VenueEvent` — Durable venue observations and acknowledgements persisted by executors
    - `TradeProjectionCheckpoint` — Materialized position/cash snapshot for fast recovery
    - `PairedExecutionGroup`, `PairedExecutionLeg`, `PairedExecutionHalt` —
      durable arming, compensation, and halt state for multi-leg paired execution
    - `Signal` — Signal events
    - `User` — System users
    - `Setting` — Settings (encrypted)
    - `Symbol` — Symbol identity with versioned attributes (native_symbol, base, quote, asset_type) via SCD Type 2.
      Archive symbols for filesystem paths are derived from the anchor row (first version per public_id)
    - `SymbolAlias` — Exchange-specific symbol aliases (one row per (symbol_public_id, exchange, channel))
    - `SymbolExchangeCapability` — Exchange-specific symbol capabilities
    - `ProcessRun` — Background process execution records
    - `InstrumentSpec` — Instrument trading specifications (tick_size, margins, expiry_at, instrument_kind)
    - `UnderlyingAsset` — Canonical asset identity (e.g., S&P 500, Gold) linking instruments across exchanges
    - `InstrumentUnderlyingMapping` — Temporal link from instrument to underlying (exact/derivative/proxy)
    - `MarketSnapshot` — Whole-market snapshots used for research
    - `InstrumentFeedHealth` — Current per-symbol feed-health snapshot
      keyed by coordinator, exchange, native symbol, stream kind, and timeframe
    - `UserLoginEvent` — Authentication event log
    - `Control` — Always-on audit for commands, auth events, subscribe/unsubscribe,
      REST mutations. Includes redacted payload, outcome, and client causation linkage
      (`client_session_id`, `client_public_id`)
    - `Telemetry` — Toggleable high-volume table for pings, heartbeats, pongs, and
      GET read requests. Recording gated by `TELEMETRY_RECORDING_ENABLED` setting

    Temporal ORM models carry provenance via `TemporalMixin`. Tables with
    independent lifecycle semantics do not inherit it, including token/OAuth
    inventory, AI delegate/review/research records, market views and sources,
    trade-integrity work items/cursors, and feed-health snapshots. The temporal
    provenance fields are:

    - `session_id` (str, required) — producer session identity
    - `sequence_id` (int, required) — per-table monotonic counter for gap detection

    `StrictDataSchema` (Pydantic base) requires these fields at construction.
    Producers must obtain values from a `SequenceTracker` before creating
    the event, ensuring every payload is complete and identifiable from birth.

    Models inheriting `TemporalMixin` use this dual-key identity pattern:

    - `id` (INTEGER, internal PK) — row/version identifier for SCD2 close
        operations: SELECT → lock → close by id → INSERT new version.
        Never exposed outside the repository layer.
    - `public_id` (UUID7 string) — logical entity identifier for domain
        joins and external references. Stable across SCD2 versions.
    - `timestamp` (DateTime, system time / known_from)
    - `known_to` (DateTime NOT NULL, default KNOWN_TO_MAX = 9999-12-31T23:59:59 UTC, active rows have known_to == KNOWN_TO_MAX; query pattern: `WHERE timestamp <= :t AND known_to > :t`)

    No hard foreign keys between temporal entities. All domain joins use
    `child.instrument_public_id == Instrument.public_id` (or
    `Execution.order_public_id == Order.public_id`) with temporal filters.
    This enables future archival of closed SCD2 rows without breaking
    referential integrity.

- **SQLAlchemyRepository** (`repository.py`) — Async CRUD for SQLite/PostgreSQL
- **DatabaseRepository** (`repository.py`) — Sync access for scripts, archiver, and background updaters
- **CandleCacheArchiver** (`archiver.py`) — Exports active candle data to polygon-compatible CSV cache files per exchange/archive_symbol
- **EventArchiver** (`archiver.py`) — Exports append-only event rows (Tick, Trade, Signal, Execution, Telemetry, Control) to per-day CSV archive files with full temporal metadata, merge/dedup, and optional purge. Execution *purge* is refused (`ExecutionPurgeUnsupportedError`): deciding which execution rows are purgeable requires reading active anchor watermarks and per-scope `max(scope_sequence)` tips, but the archiver's reads and its delete are separate transactions in a separate process, serialized against the spot reconciliation anchor writer by nothing. An anchor committing between the protection read and the delete would strand rows above a live watermark and fail the counted range proof closed forever against an immutable anchor, so a filtered purge is only as sound as a lock that does not exist. Executions still export to CSV in full; only the DB delete is refused, and `executions` is rejected from `RETENTION_POLICIES` at import. Lifting the refusal requires one cross-process lock shared from anchor capture through anchor commit and by the protection-plus-delete path. Execution exports include the full scope plane (`wallet_public_id`, `exchange`, `mode`, `scope_sequence`); execution *restore* is likewise refused (`ExecutionRestoreUnsupportedError`) because the generic audit restore bypasses the execution fence and counter protocol — an anchor-aware offline reconstruction protocol is a prerequisite. These process-level refusals are backed by a **physical append-only trigger** on `executions` (`ledger_triggers.py`): on both dialects `UPDATE` and `DELETE` (and, on PostgreSQL, `TRUNCATE`) are rejected at the database with an `append-only` error through any channel — ORM, Core, raw `text()` SQL, `quoted_name(quote=False)` identifier injection, or a console on the same connection — while `INSERT` stays permitted so the fenced `max+1` ingest keeps working. The Python-layer `_guard_immutable_ledger` remains the fast, legible refusal for the six generic ORM mutation primitives; the trigger is the theorem that closes the raw-SQL / raw-identifier hole no target-parameter guard can reach. It installs from a single source both ways the table is ever built: an `after_create` DDL event on `Execution.__table__` (every `create_all`-built database) and migration 0030 (the already-existing production table), so the DDL is byte-identical by construction
- **CandleAuditArchiver** (`archiver.py`) — Exports candle SCD2 versions with full temporal metadata, grouped by `open_at` date. Closed-only exports can select a half-open UTC window on `known_to` and purge the exact versions after durable CSV publication.
- **StateArchiver** (`archiver.py`) — Generic archiver for state-SCD2 tables (Order, Position, Instrument, Setting, Symbol, etc.) with closed_only filtering and Symbol anchor row protection. Restoring `users` via `ArchiveRestorer` fails closed with `UserRestoreUnsupportedError` while `user_trading_caps` is unarchived, preventing accounts from returning without their trading caps.
- **Archive symbol resolution** (`archive_symbols.py`) — Stable filesystem-safe symbol naming derived from Symbol anchor rows, with seniority-based collision handling

### Strategies (`src/snapper/strategies/`)

Trading strategies framework:

- **BaseStrategy** (`base.py`) — Base class for all strategies
- **StrategySignal** — Trading signal structure
- **StrategyConfig** — Strategy configuration

Built-in strategies:

- `RSIReversion` (`rsi.py`) — Mean reversion on RSI
- `MACDCrossover` (`macd.py`) — MACD crossover
- `CointegrationPairs` (`cointegration.py`) — Pairs trading
- `HeartbeatConsult` (`heartbeat_consult.py`) — Scoped paper-only AI consultation exercise
- `HeartbeatConsultLive` (`heartbeat_consult_live.py`) — Live variant with AI-approved entries and rule-based exits

### Indicators (`src/snapper/indicators/`)

Technical indicators:

- `rsi` — Relative Strength Index (Python implementation)
- `macd` — Moving Average Convergence Divergence
- `ta_lib_adapter` — TA-Lib library adapter

### Messaging (`src/snapper/messaging/`)

ZeroMQ pub/sub architecture:

```mermaid
flowchart LR
    Publishers -->|connect| XSUB
    XSUB <-->|proxy| XPUB
    XPUB -->|connect| Subscribers
```

Components:

- **Broker** (`infrastructure/broker.py`) — XPUB/XSUB proxy
- **Publishers** (`publishers/`) — Market data publication. When multiple
  timeframes are configured, a publisher subscribes to the venue's `1m` stream
  only and a `CandleAggregator` (`publishers/candle_aggregator.py`) synthesizes
  the higher timeframes (5m/15m/30m/1h/4h/1d) client-side at UTC boundaries,
  publishing them on the same `market.*.candles.{timeframe}` topic family.
  Synthesized bars are also persisted to the `candles` table (tagged
  `source='synthesized'` with a `complete` trustworthy-boundary flag) when a
  higher timeframe is configured for persistence — off by default — under the
  same persist policy as `1m`. Native 1m persistence runs through a
  `NativeCandleFinalizer` (`publishers/native_candle_finalizer.py`) — the
  persistence-side peer of `CandleAggregator` and `TradeCandleBuilder`: by
  default the DB stores only the final `complete=true` bar per native 1m window
  (eliminating intra-minute SCD2 churn), while the default-off
  `persist_intermediate_candles` setting restores per-frame persistence (ZMQ
  publishes every frame regardless). The candle `source` provenance vocabulary is
  `native | calculated | synthesized` (the `ck_candle_source` CHECK constraint
  on `candles`, mirrored as `ck_shadow_candle_source` on `shadow_candles`):
  `native` for venue OHLC bars,
  `calculated` for trade-built 1m bars (see the Kraken Spot sub-bullet below),
  and `synthesized` for aggregator-derived higher timeframes. The single-source
  read cutover is gated by the
  default-off `candle_single_source` setting (when ON, `/api/candles` serves
  `5m/15m/30m` from the persisted plane instead of on-read derivation, after
  `verify-candle-coverage` confirms the plane is populated)
  (see `docs/messaging.md` "Higher-Timeframe Candle Synthesis"). An optional,
  default-off `candle_forward_fill` setting enables a time-driven flush that
  seals a wall-clock-ended window with no later 1m and forward-fills empty
  windows with a flat carried-close bar — for instruments whose warmup corpus is
  contiguous at the timeframe (24/7 crypto), never for session-based equities.
  The flag is gated per venue by the publisher's `_supports_forward_fill()` (only
  kraken spot), so it is forced off (with a warning) elsewhere and in paper
  replay. The Kraken Equities publisher runs the same flush loop only to emit, for
  contracts that stopped trading, the windows that end while CME is closed. It
  fills none. The paper publisher synthesizes from replayed 1m too, anchoring the
  aggregator's live epoch at the replay start so historical higher-TF windows are
  emitted rather than suppressed.

    - **Trade-built Spot 1m** — The Kraken Spot publisher
      (`publishers/kraken.py`) can build live 1m bars from the public trade
      feed instead of the native OHLC channel. A `TradeCandleBuilder`
      (`infrastructure/exchanges/_trade_candle_builder.py`) folds each
      `TradeUpdate` into its `(symbol, minute)` bucket and emits completed
      minutes once they age past `trade_built_finalize_grace_seconds`
      (default `12`). This path is gated by the `spot_candle_source` setting
      (default `native`; set `trade_built` to enable), which tags persisted
      rows `source='calculated'` and disables the native candle-only liveness
      watchdog. The default-off `spot_trade_built_shadow_enabled` setting runs
      a parallel A/B writer that persists trade-built 1m bars to the separate
      `shadow_candles` table (`source='calculated'`) while leaving the live
      native plane untouched — for comparing the two sources before any
      cutover.
      In live `trade_built` mode the producer's queue also carries completion
      marks (`infrastructure/exchanges/trade_candle_stream.py`): before each
      minute group that advances its boundary, and after each tick. With
      `spot_completion_follows_consumer` on (default), the candle loop sweeps
      tradeless minutes and seals higher-timeframe windows when it handles a
      mark, not on the wall clock, so a lagging consumer cannot be overtaken
      by its own flat bars or seals. The queue refuses instead of evicting;
      an overflow becomes a break with the lost minute range.
- **Executors** (`executors/`) — Per-wallet order execution on
  exchanges. One executor process per `(exchange, wallet)` pair is
  spawned at boot from active `wallet_credentials` rows; each
  instance filters incoming commands by `wallet_public_id` and loads
  its credentials via `CredentialResolver` during startup. Persisted
  `executor_<exchange>` rows are templates only; runtime instances are
  named `executor_<exchange>_w<wallet_short>` and bare templates are not
  started as live executors.
- **Schemas** (`schemas/`) — Pydantic message models
- **Topics** (`topics/`) — ZMQ topic definitions

Message types (in `messaging.schemas.data`):

- `TickData` — Price tick
- `CandleData` — OHLCV candle
- `SignalData` — Trading signal
- `TradeData` — Trade execution
- `OrderData` — Order status
- `ExecutionData` — Order execution
- `OrderRequestData` — Order request
- `AccountStateChangedEventData` — Thin committed account-state invalidation
- `HeartbeatData` — Component heartbeat

Every Data class carries `public_id: str` (UUID7), `type: Literal[...]`, and `timestamp: datetime`.

#### Guarded historical candle repair

`repair-candles` writes missing or corrected Kraken one-minute candles with an
invocation UUID as their writer session. `rebuild-synthesized-candles` binds
recorded repair receipts to the database versions they describe and derives
the containing 5m, 15m, 30m, 1h, 4h, and 1d windows. It feeds valid current
minutes through the same aggregator and row projection as live repair.

A voted rebuild binds the output predecessor and a fingerprint of the current
input versions. A lock-free preflight screens candidates before the repository
acquires `SHARE ROW EXCLUSIVE` on PostgreSQL or starts `BEGIN IMMEDIATE` on
SQLite. Under that fence it rechecks both bindings and writes up to 100 rows
whose full grids total at most 1,440 minutes. A native or calculated output,
closed-only history, or a decrease in observed volume or trade count blocks
that window. Successful replacements retain the predecessor's public ID and
close its knowledge interval at the invocation's fixed write time.

Both commands share the retry and receipt machinery. Verification authenticates
the write's artifacts and observes the higher-timeframe output and its current
inputs in one snapshot per read unit. It reports regressions, uncertain rows,
untouched windows, and exclusions across the derived scope. See the operator
workflow in [CLI reference](cli.md#rebuild-synthesized-candles).

### Account truth invalidation (executors)

Each per-wallet executor observes venue balances and positions independently
of order reconciliation and persists the resulting account snapshot. After
that durable write, and again after the matching portfolio-reconciliation
evaluation commits, it best-effort publishes an
`AccountStateChangedEventData` frame on
`portfolio.accounts.{wallet_public_id}`. The frame is only an invalidation
signal: it never carries balances or a precomputed reconciliation view.

The ZMQ-WebSocket bridge requires `read:account_state` at subscribe time and
filters every frame against the destination principal's accessible-wallet set
(global scope with effective `read:all_scopes` or `impersonate:operator`; malformed
payloads and topic/payload wallet mismatches fail closed). The browser
invalidates the active `GET /api/portfolio/accounts` query so the REST read
path remains the only builder of the time-sensitive, fail-closed view. A
60-second safety-net poll covers lossy bridge delivery and raises the client
transport-staleness ceiling after three missed polls.

Clients that can display positions with a missing mark price or unrealized
funding request `GET /api/portfolio/accounts?include_optional_position_marks=true`.
The venue mark takes precedence. If it is absent, one bounded lookup for all
affected Futures symbols can supply a local ticker price at or before the
inventory observation, within the freshness window. The response identifies
this indicative price with `mark_source=futures_ticker` and gives the tick time
in `mark_as_of`. Times with an explicit offset are normalized to UTC. An invalid
or timezone-free time string suppresses that mark, preserving the position and
its reported P&L. Legacy rows may omit the time. Unavailable operands remain
null and unavailable source and time metadata are omitted. Missing funding
prevents a complete position valuation.

The default response preserves the contract for installed clients. It omits
both metadata fields and reports positions as unavailable if displaying them
would require an indicative price or a nullable operand.

### Spot precision certification

Spot reconciliation consumes the persisted exchange column and evaluates each
asset's balance and fee evidence planes independently. The pure
`spot_precision_certification.py` predicate is the single certification
authority: it binds exact provenance families to their venue and plane,
recomputes content versions, enforces the current documentary floor and
artifact dates, applies strict 12-hour freshness to observed evidence, and
rejects a current plane whose decimals are `NULL`. Documentary evidence stays
fresh only while its exact reviewed artifact remains current. Instrument-spec
fallbacks use the same venue binding and digest checks; in particular, Kraken
CCXT precision can certify only a Kraken account.

Walutomat's authenticated balance producer uses those same artifact checks
before applying the documentary minimum, then persists the candidate's own
exchange identity. A newer complete-provenance row with `NULL` decimals is an
explicit plane revocation; neither a sibling plane nor an older ratcheted
maximum can restore certification.

### Spot anchor bootstrap

The immutable `portfolio_spot_reconciliation_anchors` row is the base case of
spot execution replay: it certifies that one venue-reported balance snapshot at
a named venue history point `H0` corresponds exactly and completely to the
local execution ledger's sealed prefix `[1..W]`. The account observer attempts
the bootstrap each live cycle while an account is unanchored (gated on the
venue's `account_history_capability`): it reads the venue history tip `H0`
BEFORE the watermark capture, rides the capture to the reconciliation task,
then re-reads balances and the tip (`H1`) and gathers precision, margin,
chain-tip, and fill-witness evidence. Two pure authorities decide:
`spot_anchor_witness.py` reconstructs each execution's venue history item ids
by composition (the immutable exec-id cumulative partitions each order's
`account/history` fills by monotone interval, cross-checked against the
`market_fx/orders` cumulative totals in exact `Decimal`), and
`spot_anchor_bootstrap.py` proves the full obligation set — quiescence
(`H0 == H1`, equal double balance read), a reverse-coverage bijection between
the sealed prefix and the owned fills of the history page, no reserved funds on
either balance read, per-asset precision certification, cash-only margin, and a
ten-instant read-order chain the schema also CHECK-enforces. The writer
(`record_spot_reconciliation_anchor`) re-reads
the committed `max(scope_sequence)` inside its insert transaction and refuses
unless it equals the anchor watermark, so the certified range is empty at
birth. Everything fails closed: any missing read, unmappable exec id, witness
inconsistency, or named refusal degrades to no-anchor-retry-next-cycle (the
observer's balance snapshot is never at risk), and only a fully proven
observation is sealed — once, immutably. The anchor's `venue_cursor_value`
(`H0`) is the left endpoint for the subsequent replay-range proof.

Every row of the seal page (the newest history rows, all at or below `H0`) is
classified by ownership, never by `orderedBy`. The owned order set `S` comes
from one database snapshot read after both captures
(`spot_anchor_ownership.py`): every current Order of the wallet and mode,
left-joined to its current Instrument. An Order whose Instrument is missing,
dangling, multiply active, or conflicting blocks the bootstrap for every
exchange; only resolved Orders of the account's exchange contribute their venue
order ids to `S`, and trade commands never assign ownership. Because Order
persistence is best effort after the venue accepts, an unresolved-submit gate
settles each create or submit command only through a terminal status whose
venue order id lies in `S`; anything else — a command without a venue order id,
an Order of the wallet and mode without one (on any exchange), a live status, a
status outside the closed set, an in-scope command left without a current
version in scope — refuses `own_submit_unresolved` before any row is classified,
so an own order whose acceptance is not yet persisted can never pass as
external. The ordinary exception is a reviewed never-submitted exclusion
(`never_submitted_commands.py`): a `failed` or `rejected` command whose whole
history stayed before acknowledgement, with exactly one pre-venue or refusal
event, no venue order id and no Order, is settled only when the SHA-256 digest
of its exact snapshot facts is pinned in code after a human review. The facts
are rebuilt on every evaluation, so any later version, event or Order voids the
exclusion, and no status text or generic rejection event proves anything by
itself. A seal-page row whose `submitId` names an excluded command refuses
`never_submitted_command_on_venue`. Then a correcting entry refuses; a row of an order in `S` must be MARKET_FX, witnessed by a
committed execution, or COMMISSION, proven against that order's venue totals and
witnessed fills; MARKET_FX or COMMISSION without an order id refuses as manual
and unattributed; a row with an order id outside `S` is external, and so are
PAYIN, PAYOUT, TRANSFER and DIRECT_FX rows without an order id while the venue
adapter pins that it initiates none of them; anything else refuses. Each
execution's decoded venue order id must also equal its Order's venue order id
in `S`. External economics are already inside the independently read balances,
and the anchor's provenance gains `:external_observed` when any were seen.

This classification exists only at the cut: after it, the anchored certificate
still refuses any activity Snapper does not own. Owned and external rows alike
rest on two venue premises — order ids are never reused across the account's
instruments, and every order placed through the API carries its order id in the
history. An excluded venue refusal needs a third premise: a create answered
with HTTP 200, a valid `success=false` envelope, a documented definitive error
and no contradictory order evidence leaves no order. The three premises and
any reviewed sources are represented by `walutomat_order_ownership_artifact.py`.
The general guarantee ships unrecorded. The ordinary bootstrap therefore
reports `venue_ownership_guarantee_unrecorded`. A separate reviewed opening
can establish what happened in one specific history window, as described
below. Without order-finality seals, an owned order's economics that
the venue's totals already show beyond the cut refuse the seal, while a fill or
fee that becomes visible only after the totals were read lets the seal stand
and then refuses the first anchored certificate. That never yields a false
`matched`, but the immutable anchor stays uncertified, with no automatic
re-anchor.

While a wallet has no anchor, the Walutomat executor runs a bounded opening
scan after it captures the venue history tip. It reads balances, active orders,
and both unfiltered and `dateFrom` history. The unfiltered walk follows each
relevant currency through the pre-window row that links its history. The
filtered walk independently checks which rows belong to the window. Two passes
at the same current tip and credential revision must return the same evidence
digest.
The executor logs the scan verdict and any refusal reasons in `opening
history scan result`. The scan is read-only. Recording the opening balance
remains a separate step that requires execution and balance witnesses.
For history attribution refusals, both passes log counts grouped by window
scope, recognised operation type, UTC day and the reasons that appeared
together. Tip-only records have no operation day in this diagnostic. The
summary also gives distinct and missing transaction, order and submission
counts across those rows. The groups contain no row identifiers or amounts.
Before-window groups describe individual timestamps. A per-currency opening
cut also needs the complete transaction and balance history at that boundary.

An unreviewed scan cannot establish the opening balance. An independent
review must cover the exact command histories, venue events, order linkage,
refusals and two matching passes. Only the digest of that evidence belongs
in `REVIEWED_WALUTOMAT_OPENING_DIGESTS` in `walutomat_opening_proof.py`.
The set is empty until a window has been reviewed. Each approval applies only to its
specific tip, key revision and account. Keep identifiers and balances private.

Set `WALUTOMAT_PRIVATE_SCAN_RECEIPT_DIR` on the executor to retain private
review evidence. Create the directory on an operator-only filesystem that
enforces POSIX file modes and supports hard links before starting the executor.
The empty default disables capture. On native Windows the writer refuses
capture before opening a file.
For two clean passes with the same digest, the executor writes one mode
`0600` `<digest>.json` file containing the exact bytes hashed by the scan.
The staged file must report mode `0600` before the writer passes it any bytes.
The operator can verify the file with SHA-256 and review row attribution
locally. A write runs in the background. The observer continues if the
directory is unavailable or another receipt write is still in progress.

For a reviewed digest the executor runs both passes again, checks that the
wallet, key revision, history tip, command population and exact balances
still agree, and requires zero reserves. Only eligible failed or refused
commands in that window can be excluded for this one opening. The execution
witnesses, currency precision, no-margin and watermark checks still apply.
The writer rechecks the credential, fresh account observation, command
history and committed execution tip in the insertion transaction. For
PostgreSQL the writer tries the wallet execution fence and locks the
ownership tables in share mode with `NOWAIT` only after all venue reads.
An active writer defers the opening. The guarded transaction has a
two-second budget. The immutable row records the digest in its
`walutomat-window-v1` provenance.
An interrupted attempt must gather fresh evidence. After insertion the
next independent observation must reconcile against the opening before
the account can report `matched`.

The insertion waits up to about one second for the wallet's execution fence,
because orders and fills of the wallet's other exchanges use it too. If the
fence stays busy, the opening is refused as `wallet_busy`. After any refusal
the next attempt follows after ten minutes at the earliest. The warning
`opening history scan degraded` names the check that refused, for example
`credential_changed`, `population_changed` or `execution_watermark`.
`sources_busy` means that another writer had a row or table that the
insertion locks without waiting. The warning contains no amounts, IDs or
database messages.

A fee can hide the credit leg when the scan stops at the last pre-window
entry for each currency. If the two retained API entries are a currency
exchange and a commission in different currencies with the same transaction,
order, submission and origin, each pass can read a wider history at the same
tip and look up that order. The wider history must reproduce the original
rows and the balance chain. Both exchange legs and the commission must agree
with the totals of a closed, fully filled order that finished before the
window. Any conflicting identity, correction, active order, local overlap or
incomplete evidence preserves the refusal. Only the two retained entries can
then lose their unknown-order and unknown-submission refusals. The scan
neither claims the historical order nor records an opening balance.

Once an anchor exists, spot execution replay is live: the dispatch
feeds the evaluator a transactionally consistent bundle — the anchor, the
replay range `(W_anchor, W_boundary]` proven contiguous by count, instrument
identities and specs pinned to the capture's `as_of`, the certified precision
plane over the anchor∪venue∪replay assets, and the previously confirmed assets
guarded by anchor epoch. The bundle also re-derives the execution hash chain
from the anchor's sealed tip through the newest matched checkpoint to the
boundary (regression, divergence, or a broken fold refuse by name), and every
full verdict durably records its boundary tip as the next cycle's anti-rollback
checkpoint. Walutomat permits price improvement, so the execution price is never the limit
price: each fill carries the venue's EXACT opposite-currency amount
(`counter_amount_decimal`), which the replay folds verbatim for the quote leg
(dropping the half-tick price-improvement tolerance the `size * price`
approximation required) — without it every improved fill produced a permanent
false `mismatched`. That exact amount is sealed into the execution hash chain
(bumped to `v2`); the extension was made while `W = 0`, before any chain tip is
sealed, so no committed tip is invalidated.

Real balance divergence therefore fires `mismatched` immediately, and
`matched` is gated behind the venue-cursor certificate: for an
anchored account the observer additionally captures the history tip `H_E`
before the watermark, then — after the snapshot commits — the fill legs of
every in-range order, the confirming tip, and the ascending history range
`(H_anchor, H_E]`; the pure `walutomat_history_certificate` validator then
proves the tip double-read, the closed-range pagination, the full
`balanceAfter` chain fold seeded from the anchor's balances, the operation
taxonomy (external flows and correcting entries refuse), and the range-side
witness bijection (reusing the bootstrap's composition authority), emitting a
scheme-bound cursor with a digest of the folded range. Only a certified
boundary reaches the evaluator with `venue_cursor_certified=True`; any
refusal keeps the honest uncertified path, and its named reason replaces only
the evaluator's generic `uncertified_boundary` incomplete — the mismatch-first
gate order guarantees a certificate failure never suppresses a computable
`mismatched`. Every capture failure degrades to absent evidence with a named
log; the balance observation itself is never at risk.

Two claim-domain facts are recorded rather than assumed. Leg completeness is
enforced in code: every witnessed fill must carry exactly its base and quote
legs, and each order's COMMISSION history items must sum exactly to the
venue-reported cumulative commission, so an in-flight quote or fee leg refuses
instead of sealing balances a later item would double-apply. And the
un-ingested-fill / manual-activity checks are proven over the OBSERVED history
window, not the account's whole past: activity older than the page is absorbed
into the sealed balances (replay never re-applies pre-cursor items), and the
anchor's `provenance` durably records the claim strength — `:genesis` when the
page held the entire account history, `:windowed` otherwise.

### Venue reconciliation (executors)

Executors can periodically poll exchange REST APIs to reconcile local
pending-order state against the exchange's authoritative view. This
detects two failure modes that WebSocket streams alone miss: **fill
gaps** (exchange has more filled quantity than the executor observed)
and **disappeared orders** (pending orders absent from the open-orders
snapshot). The same cycle also works the durable command plane in both
directions: **ghost orders** (open venue orders no executor is
tracking) are adopted, and **dispatched commands** with no venue
evidence are verified against venue truth (see below).

Always-on — runs alongside the executor's order handler, heartbeat,
and private fill-stream tasks, all of which run as supervised loops
(no feature flag; the defensive polling is cheap enough that gating
it provided no value). Reconciliation cycles are serialized on an
executor-level lock: the periodic 60s cycle and the fill-stream
supervisor's post-reconnect heal cannot run concurrently and
double-emit the same corrective. Each cycle — including lock
acquisition — is bounded by a 300s timeout, so a hung venue call
cannot hold the lock forever and wedge both loops; a cancelled cycle
is safely recomputed next period because correctives carry stable
synthetic ids.

**`_reconcile_fill_gap`** (in `messaging/executors/base.py`)
emits a corrective `ExecutionUpdate` covering the observed cum-qty
delta, stamping the synthetic execution with the deterministic
`exec_id=recon-<exchange_oid>-c<venue_cum>` — re-emitting the same
gap (after a failed publish, or again at the next startup recovery)
dedupes at every consumer instead of double-applying, while a gap
whose venue cumulative advanced gets a fresh id. The missing part is
booked at the price that was paid for it: the venue's average over the
whole order, less what the booked fills already cost. The limit counts
only on venues that report no average. Correctives carry
venue-true fees instead of fabricating fee=0: the snapshot's
order-level running commission, or the venue fills-summary total,
rides the frame's cumulative `cum_fee`. When a venue-implemented fee
source is transiently unusable (failed lookup, partial fills page,
no usable rows yet) the corrective is deferred rather than freezing
a fee-less emission under its stable exec id; the deferral is
bounded at five recon cycles, after which the corrective emits
fee-less with a CRITICAL manual-reconcile signal. A venue reporting
neither a snapshot-level running commission nor a per-order fills
summary emits fee-less as before.

**`_reconcile_disappeared_order`** (in `messaging/executors/base.py`)
calls `get_order()` on orders missing from the open-orders snapshot to
determine their actual terminal status (CLOSED / CANCELED / EXPIRED),
emits any residual fill gap first, then publishes the terminal
`ExecutionUpdate`. Walutomat's polling client never guesses
filled-vs-canceled for a disappeared order whose final-state query
fails: the order stays tracked and the query retries every poll
cycle, escalating to a single CRITICAL log after ten consecutive
failures while still retrying — no terminal state is ever fabricated.

Kraken Futures no longer lists an order five seconds after its end. Its
`get_order()` then reads the end from the newest 100 fills of the account. An
order whose fills cover its size is CLOSED. A partly filled one is CANCELED
once its last fill is a minute old, if the list reaches back to the order. An
order without fills isn't found, so it stays tracked.

Kraken may show the last fill late, so such a part isn't final yet
(`final_fill_inferred`). The executor books it at once, but takes it as final
only when a second read, at least a minute later, finds the same quantity and
every listed fill is booked under its own id. Until then the order stays
tracked, also if a read fails or the cancel is repeated. The review ends at the
first read later than six minutes after its start, but never before Kraken
could be read, and not at the first answer after an outage or a restart. A
restart treats an inferred end the same way. If only the status fails, the list
of fills still says what to book. Without proof the order then closes with no
final quantity. A reported fill that isn't booked still holds it.

An order that Kraken calls cancelled goes through the same review if its filled
quantity is missing or contradicts the size of the order. Such a status counts
as a read only if the list of fills can be read as well. An empty list counts, a
failed or unusable one doesn't. A list with a row that names no order may lack a
fill: its known fills are booked, but it never ends a review. A contradictory
quantity that is higher than what is booked holds the order like a reported fill.

#### Ghost-order adoption and dispatched-command verification

A `DISPATCHED` trade-command row is durable pre-send intent, so the
recon cycle also works the durable command plane.

**Ghost adoption**: an open venue order absent from the executor's
pending set is attributed via a strict create/submit command lookup
by client order id (cancels share the original order's cid; multiple
active matches raise instead of guessing) and adopted with the
original request rebuilt from the command row
(`application/trade/command_request.py`, shared with the outbox
publish path) so shard attribution survives adoption. Foreign/manual
orders and other wallets' orders are never touched. Orders whose cid
was already pending when the open-orders snapshot was taken never
adopt from that snapshot (a stale snapshot would double-count a
corrective). Adoption seeds the fill watermarks from the durable
venue-event rows fail-closed — the engine books corrective deltas,
so an untrusted zero watermark would double-book — and repairs the
durable `orders` row so coordinator restart recovery re-arms engine
intent.

**Dispatched verification**: active dispatched create/submit
commands past a minimum age whose cid has no resolving venue
evidence (a lone unknown-submit row does not resolve — parked
entries lost to an executor restart land exactly here) are verified
by client id under a per-cycle fairness cap with index rotation. A
found order is adopted. Venue-verified absence twice in a row
rejects only under publish-success-before-terminal semantics (the
durable `order_rejected` row is written only after a confirmed
REJECTED publish — a premature terminal row would exempt the command
from the sweep while the engine guard stayed held), only while the
command is young enough that the venue's bounded closed-order
lookback keeps absence authoritative (older commands escalate
WARN-only), and never when the dispatch TTL is disabled — a frame
can then legitimately be in flight at any age, so absence may never
auto-reject.

**False-rejection heal**: a command found OPEN on the venue after a
durable REJECTED is adopted and its rejection durably restored to
ACCEPTED through a retried restore queue; the coordinator's
reconciliation loop runs a restart-proof resurrection pass for
REJECTED rows whose live venue evidence postdates the rejection, and
the next fold cycle re-derives the true state from the full event
history.

**Adopted-order intent re-arm**: every adoption-shaped ACCEPTED
publish (ghost adoption, ambiguous-submit verification, false-reject
heal, startup recovery of a venue-verified-open row) carries
`reason="adopted"` (`ORDER_STATUS_REASON_ADOPTED`, a shared wire
constant), and the running coordinator re-arms a RELEASED engine's
in-flight guard on exactly those frames — an engine that consumed a
false REJECTED, or whose lazy timeout valve cleared, would otherwise
emit a new order on the next signal while the adopted one still works
the book. The re-arm never clobbers a newer live intent, skips frames
whose registered shard mismatches the routed engine, and refuses cids
already retired by an honest terminal (FILLED fill,
cancelled/expired confirm); a refused or stale adopted frame also
suppresses the TradeService shadow-write so it cannot regress a
FILLED projection back to ACCEPTED. A failed adopted publish is
retried each recon cycle because that frame is the running engine's
only re-arm signal.

#### Market orders without price — venue-fills VWAP heal

If a market order's exchange snapshot reports `price=None` (Kraken
Futures snapshots carry only `limitPrice`), the fill-gap path first
asks the venue for the order's own fills via
`ExchangeClientBase.get_order_fill_summary` (venues with a real
per-order fills source set the `supports_fill_summary` capability
flag; the same aggregate also supplies corrective fees) and uses the
venue-true VWAP — but only when the fills page covers the **whole**
filled quantity within a relative `1e-6` tolerance; a partial page is
refused rather than silently skewing VWAP. The CCXT snapshot builder
additionally backfills `price` from the executed `average` when the
venue reports one. Only when the venue reports neither a price, nor an executed
average, nor whole-coverage per-order fills does the path log an
ERROR (`"no price on market order, skipping corrective fill"`) and
skip the corrective emission — recovery then depends on a later
snapshot populating `price`, or manual reconciliation against the
exchange's fill history. Operators seeing this ERROR should not patch
Snapper to approximate from ticks; the skip is an intentional
trade-off (predictable behaviour + observable gap) over silent
approximation drift.

#### Private fill-stream supervision

The private execution WebSocket stream is supervised, not spawn-once.
`_supervise_execution_stream` (in `messaging/executors/base.py`)
treats ANY termination of the stream handler — venue SDK
reconnect-budget exhaustion, a raised error, or a clean generator
return — as death and respawns it with capped jittered exponential
backoff (1 s → 60 s, reset after 300 s of healthy runtime), never
abandoning. Previously the stream was started once: after an outage
exceeding the SDK's internal reconnect budget (~2 min futures,
~5 min spot), fills went permanently dark while the process kept
reporting RUNNING.

Death is detectable because the venue clients raise instead of
exiting cleanly: the spot executions generator raises
`ConnectionError` when its consume loop ends on a terminal SDK error
(closing the poisoned client), ensure-connected on both venues
rebuilds a slot whose client carries a terminal SDK error instead of
returning it as connected, and subscribe sends are bounded by a 5 s
timeout so a wedged socket cannot hang an attempt.

Resubscribe is idempotent: subscription is snapshot-free at the
source (spot subscribes with order/trade snapshots disabled; futures
drops `fills_snapshot` frames) because startup recovery and the
recon loop own snapshot-shaped state — a venue snapshot replayed on
top of recovered watermarks would inflate cumulatives above venue
truth. Before each post-death re-entry the supervisor runs a
best-effort reconciliation pass so the dark-window fill gap is
healed before the stream re-attaches.

Per-order fill booking is atomic: each tracked order carries a
`fill_lock` serializing the dedupe gate, delta build, durable
venue-event write, publish, and watermark advance across the stream
task, recon correctives, orphan flush, and cancel handling. Two
cumulative watermarks are kept per order: `last_seen_cum_qty`
(committed — advances only on publish success, so ZMQ deltas anchor
to what the engine actually received) and `last_recorded_cum_qty`
(durable — advances on venue-event write success, so additive
checkpoint replay of the durable rows sums to venue truth whichever
prior step failed). The same dual-plane pattern covers fees:
per-currency signed fee watermarks (`last_recorded_fee` durable,
`last_published_fee` published) anchor fee attribution — cumulative
`cum_fee` frames set their currency's entry, per-fill fee frames add
— so successive gap correctives attribute exactly the
not-yet-attributed remainder and never re-charge fees that live
per-fill frames already booked.

#### Executor loop supervision and escalation

The same supervisor pattern covers every executor loop, not just the
fill stream: a generic `_supervise_loop` (in
`messaging/executors/base.py`) wraps the order handler, the heartbeat
loop, and the reconciliation loop with the identical capped jittered
exponential backoff (1 s → 60 s, reset after 300 s of healthy
runtime). Before respawning the order handler the supervisor rebuilds
its SUB socket — re-entering on a poisoned socket would just die
again. Previously a died order-handler task was a permanent invisible
order-execution outage while the process kept reporting RUNNING.

A `_supervise_loop`-wrapped loop that keeps dying for 1500 s without
a 300 s healthy run escalates: the supervisor raises
`ExecutorTaskDeadError` out of `start()`, sibling tasks are
cancelled, ZMQ sockets are closed, and the process launcher rebuilds
a fresh service instance — safe because startup recovery emits
corrective fills. The fill stream's dedicated supervisor backs off
indefinitely and never escalates. The ceiling deliberately
exceeds the launcher's 1200 s healthy-uptime budget reset, so
escalation-driven restarts retry slowly forever instead of exhausting
the restart budget; only fast startup crash-loops exhaust it.

An unreachable database does not spend the restart budget of a live
strategy. The one-shot round trip waits in its poll loop and reads its
journal again once the database answers, so a claim that did commit is
observed and never repeated. When the launcher itself cannot read the
live configuration, it retries with delays of 2, 5 and then 10 s (plus
jitter) until the database is back, without parking the process. A
refused scope still spends the budget and parks it. Waiting does not
extend the journal's deadlines: a leg that passes its three-minute
deadline during the outage becomes an incident for the operator.
The launcher also spends no budget on an executor that can't read its
settings or credentials, or store its first account read, because the
database is away.

A venue that is away doesn't spend the budget either, because the
executor waits for it inside its start
(`messaging/executors/patient_start.py`). The guarded private reads drop
the original error, which can hold signed headers, and keep only safe
facts (`PrivateReadFailure`): the kind of outage, the wait that the venue
asks for, and whether the request has left. An outage becomes a
`VenueUnavailableError`, and the start repeats its preparation with
growing pauses. Every other error ends the start and counts as a failed
one. The route selection uses the same facts, so a key check changes to
the second route when the first one could not be reached. During the wait
the executor holds its ZMQ sockets and its HTTP connection, but no
private stream, no database transaction and no lock. After a minute it
reports an error and recommends a halt; the running executor releases it
with good reconciliations of its own. That halt is for signals of
strategies; an order that somebody places by hand doesn't wait for it.
Before its order handler takes the first command, the Futures executor
gives its loop ten seconds for a pass that reads every open position, so
an overdue close normally goes before new orders. After that time the
commands go on, and the log and the heartbeat say so.

Executor heartbeats report honest status derived from these
supervision seams instead of a hardcoded HEALTHY: active death
streaks, a reconciliation progress clock (recon swallows its
per-cycle failures by design, so it can fail forever without dying —
only progress age shows that), the age of the order command currently
in flight (a command wedged inside its venue call never dies and
never progresses), an unhealed accept-event backlog, confirmed cancel
terminals not yet recorded, and parked ambiguous submits all degrade
the published status to WARNING or
ERROR. The computation is crash-proofed: a raising status read
degrades to WARNING with the failure in the reasons, never heartbeat
absence or false HEALTHY. Restart-budget exhaustion at the launcher
is paged through the same heartbeat pipeline (see "Restart watchdog
and parking" under Processes).

### Application (`src/snapper/application/`)

Business logic:

- **Engine** (`engine/`) — `TraderCoordinator` is the multi-symbol trade runtime coordinator; `TradingEngineService` is the per-instrument engine that turns signals into `TradeCommand` rows and order requests
- **Trade** (`trade/`) — Trade-domain services: `trade_service.py`
  (in-memory command and position read model, fill deduplication,
  funding accrual application, and reconciliation halt feedback),
  `outbox.py`
  (outbox-driven publishing with wake-up + polling fallback),
  `reconciler.py` (trade-command lifecycle fold, evidence-scoped
  stale-command scan, and reconciliation failure feedback),
  `command_request.py` (rebuilds the original order request from a
  durable command row — shared by the outbox publish path and the
  executor's adoption sweeps)
- **Process Manager** (`process_manager/`) — Process management
- **Services** (`services/`) — Application services, including
  `market_cache.py` (in-process 1m candle cache and pair-stat snapshots)
  and `market_persist_policy.py` (runtime policy deciding which
  market-data streams are persisted to DB versus cache-only)
- **Updaters** (`updaters/`) — Data updates (symbols, historical). A symbol
  update writes to the database in a worker thread, so the API keeps
  answering. The three Kraken updaters first read what is stored
  (`symbols/stored_catalog.py`). They leave an unchanged row alone, without
  a query or a row lock of its own, and compare all specifications in one
  step at the end
- **Risk** (`risk/`) — Risk defaults and sizing models
- **Portfolio** (`portfolio/`) — Signed long/short portfolio accounting
- **Retention** (`retention/`) — Periodic archive-and-purge scheduler
  (`RetentionScheduler`, `scheduler.py`) started by the FastAPI lifespan
  (a lifespan task, not a Process Manager process). Each
  `RETENTION_INTERVAL_SECONDS` tick (default 3600) drives the event
  archivers per the declarative `RETENTION_POLICIES` (v1: `telemetry`
  only, 1-day residency), exporting rows under `RETENTION_OUTPUT_DIR`
  before purge. `RETENTION_DISABLED` skips the eager run and the loop
  (the `/api/metrics/retention` route stays mounted, reporting disabled);
  `RETENTION_DRY_RUN` forces export-without-purge; `executions`
  is rejected at import (append-only — the archiver refuses its purge)

Migration 0076 supports `candles-audit` close-time windows with a partial
`(instrument_public_id, timeframe, known_to)` index on closed versions. Each
instrument and timeframe lookup can range-scan `known_to` within eligible
candle partitions. For a large PostgreSQL deployment, prebuild
matching leaf indexes concurrently before applying 0076 in a quiet window.
Creating the parent index takes write-blocking locks until commit.

Migration 0080 maps every active paper instrument that has no
`source_exchange` to `kraken`, when exactly one active Kraken instrument exists
for the same symbol. Without a source a paper holding has no price: its position shows
no mark, and the P&L activation anchor of a scope that holds it cannot be
created. The source-less version is closed and a successor is inserted at the
same `timestamp`, so fills booked before the migration resolve to the Kraken
series too. The closed version is left with an empty validity interval, and the
historical instrument-symbol reference read never returns an empty
intersection, so it cannot appear as a conflicting `paper` price reference.
Earlier closed versions are not changed. A paper instrument with no Kraken
twin, or with more than one, is left as it is and named in a warning. Each
successor carries the migration's fixed `session_id` and, as its `sequence_id`,
the row id of the version it superseded. The downgrade removes exactly those
successors and reopens exactly the recorded versions.

### Infrastructure (`src/snapper/infrastructure/`)

External integrations:

- **Exchanges** (`exchanges/`) — Exchange clients (Kraken, Walutomat).
  `kraken_sdk_patches.py` is a version-coupled patch layer over
  python-kraken-sdk (3.3.x) that the Kraken venue implementations
  install at import time, so every process that builds a Kraken WS
  client — executors as well as publishers — is covered. Among its
  fixes is WS teardown hardening: the stock SDK reconnect backoff
  sleeps uninterruptibly (up to ~3 min), so a venue-bounded `close()`
  firing during it leaked one aiohttp `ClientSession` per rebuild
  cycle and the abandoned reconnect later spawned orphaned child
  tasks. The hardened reconnect polls the stop flag during backoff
  and reaps its children on every exit path, and
  `force_close_ws_client()` finishes teardown directly — cancel run
  tasks, bounded drain, close the session — whenever a venue's
  bounded `close()` times out or raises.
- **Market Data** (`market_data/`) — WebSocket feeds
- **Symbols** (`symbols/`) — Symbol mapping
- **Security** (`security/`) — Settings encryption
- **Logging** (`logging/`) — Logging configuration

### Server (`src/snapper/server/`)

FastAPI application:

- **App Factory** (`app.py`) — `create_app()` with lifespan management
- **REST API** — HTTP endpoints
- **WebSocket** — Real-time streaming via ZMQ bridge
  with per-frame scope filters for `ai_reviews.*`, `orders.events.*`,
  `portfolio.accounts.*`, and `alerts.*`
- **Static Files** — Frontend dashboard
- **ClientProvenanceMiddleware** (`provenance_middleware.py`) — Extracts client
  provenance from mutation requests, runs per-session gap detection, records
  mutations to `control` table and GET reads to `telemetry` table

### API (`src/snapper/api/`)

Shared API schemas and WebSocket auth helpers (not route definitions):

- **Schemas** (`schemas/`) — Pydantic request/response models (health, process, settings).

    Schema class hierarchy:

    ```text
    BaseModel
    ├── PartialBody           — extra="ignore", strict=True (GapEnvelope, WsTokenPayload)
    ├── StrictBody            — extra="forbid", strict=True (request bodies, nested DTOs)
    │   └── StrictDataSchema  — + provenance (all event payloads, REST/WS/ZMQ)
    │       ├── PayloadRequest[T]
    │       ├── PayloadResponse[T]
    │       └── PayloadListResponse[T]
    ├── ExchangeResponse      — extra="allow", strict=True (exchange API parsing)
    ├── ExchangeRequest       — extra="forbid", strict=True (outgoing exchange requests)
    └── BaseSettings          — BootstrapSettingsLoader (env var config)
    ```

- **Auth** (`auth/`) — WebSocket token service and schemas

Route modules live closer to their domains: `server/app.py` (assembly and
data endpoints), the per-domain `server/*_routes.py` modules (orders,
execution plans, trailing stops, position cycles, paired execution,
backtests, wallets, operators, credentials, AI reviews/delegates, alerts,
alert defaults, devices, metrics, market cache/coverage/feed-health, scope
grants, egress health, processes, strategies), `config/settings_routes.py`,
and `auth/routes.py`.

REST endpoints return the same Data schemas used by WebSocket messaging
(`messaging.schemas.data`): `OrderData`, `SignalData`, `ExecutionData`,
`PositionData`, `CandleData`. Old REST-specific schema modules were removed.

### Auth (`src/snapper/auth/`)

Authentication system:

- JWT tokens with access/refresh via HTTP-only cookies
- CSRF protection
- Permission-based authorization. Roles are only stable names for the
    `ai_researcher`, `ai_reviewer`, `ai_delegate`, `viewer`, `auditor`, `operator`, and
    `admin` base permission sets, plus user-management values and display
    labels. Every REST, WebSocket, frontend, iOS, and MCP capability decision
    consumes effective permissions rather than role identity or rank.
- Role-bounded token downscoping. A token can remove permissions from its
    named set but cannot add permissions outside it. The structural
    `impersonate:operator` grant is non-downscopable, preserving historical
    admin-wide scope while allowing runtime scoping to consume effective
    permissions. New tokens use permission-scope version 4; older tokens retain
    role-bounded historical self-service, scope-topology reads and position-reader
    anchor initialization. Those compatibility projections never add auditor
    capabilities. Session profiles expose the resulting
    `effective_permissions` to clients.
- Read-only operator visibility for `viewer`, including market data and views,
    account state, scoped wallets and portfolio, orders, positions,
    signals, AI-review decisions, P&L, backtests, strategies, process state,
    health, AI integration, and notifications. It has no trading, process,
    strategy, backtest, diagnostic, AI-integration, or administrative control
    permissions; ownership-constrained notification-device self-service
    remains available. REST wallet reads combine operator scope grants with
    personal `wallet_user_read_grants`; trade mutations use operator grants
    alone. WebSocket wallet filters and MCP tools currently still use the
    operator-grant plane, so a personal REST read grant does not by itself
    authorize those transports.
- Global read-only administration for `auditor`, with dedicated user, settings,
    desk, credential, scope and position-cycle read permissions. `read:all_scopes`
    expands observation without granting impersonation or trade authority and
    can be removed from a scoped token. Administrative forms remain inspectable
    with disabled mutations. Account writes require `manage:self_account`, and
    P&L anchor initialization requires `initialize:pnl_anchors` plus trade scope;
    neither write capability belongs to the auditor. Native and React clients
    retain local language changes without attempting account synchronization.
- Complete-catalog mapping for `admin`. Its named set is constructed from
    all 43 `Permission` values, including `impersonate:operator` for global
    wallet and operator scope.
- Dedicated mutation permissions keep read grants read-only:
    `create:backtest_comparisons` controls comparison creation,
    `manage:runtime_diagnostics` controls tracemalloc, and strategy
    configuration/start/stop use their matching strategy permissions rather
    than the coarse non-strategy `manage:processes` permission.
- WebSocket authentication

### MCP (`src/snapper/mcp/`)

Model Context Protocol server mounted at `/api/mcp` as a Starlette
sub-application. Exposes read/query tools plus permission-gated order
actions (`submit_manual_order`, `cancel_order`) in `tools.py`, consumed
by AI delegates over Streamable HTTP. The mount re-applies its own
middleware stack: feature-flag gating, bearer auth (`auth.py`), and
per-principal rate limiting (`rate_limiting.py`); each tool handler
runs output sanitization (`output_sanitizer.py`) and returns a
structured error envelope (`error_envelope.py`). See
[ai-integration.md](ai-integration.md) for the delegate flow and the
`@mateusz-klatt/snapper-mcp` client plugin.

### CLI (`src/snapper/cli/`)

Command-line interface (Typer):

- Server and infrastructure management
- Database operations
- User management
- Market data updates

## Data Flow

### Market Data and Signal Flow

```mermaid
flowchart TB
    Exchange["Exchange WebSocket / REST"] --> Publisher["Market Data Publisher"]
    Publisher -->|market.*| Broker["ZMQ Broker"]
    Broker -->|market.*| Strategy
    Strategy -->|signals.*| Broker
    Broker -->|signals.*| Runtime["Trade Runtime"]
    Broker -->|market.*| Bridge
    Bridge --> WebSocket["WebSocket<br/>Dashboard"]
    Runtime -->|orders.commands.*| Broker
    Broker -->|orders.commands.*| Executor
    Executor --> API["Exchange API / private WS"]
```

### Order Flow

```mermaid
flowchart TB
    Signal["Strategy Signal"] -->|ZMQ| Runtime["Trade Runtime"]
    Runtime --> Engine["TradingEngineService\n(per instrument / shard)"]
    Engine --> Command["TradeCommand\n(durable DB command log)"]
    Command --> Dispatch["Command dispatch\n(OutboxDispatcher)"]
    Dispatch -->|orders.commands.*| Executor["Order Executor"]
    Executor --> Exchange["Exchange API / private WS"]
    Exchange --> VenueEvent["VenueEvent\n(persisted by executor)"]
    VenueEvent --> Facts["Order + Execution\nfacts in DB"]
    Executor -->|orders.events.*| Runtime
    Runtime --> Trade["TradeService\nshadow read model + checkpoint state"]
```

## Database

SQLite for development, PostgreSQL for production.

### Schema

```sql
-- Market data (joined to instruments via instrument_public_id)
instruments         -- Financial instruments (logical key: symbol_public_id + exchange)
candles             -- OHLCV data
shadow_candles      -- A/B shadow plane for trade-built 1m candles
ticks               -- Real-time price snapshots
trades              -- Transaction history
market_snapshots    -- Research snapshots (SCD2 per instrument, one active row each)
instrument_feed_health -- Current per-symbol feed health snapshots

-- Trading (joined to instruments via instrument_public_id)
orders              -- Order history (mode: live/paper)
executions          -- Order executions (joined to orders via order_public_id)
positions           -- Portfolio positions (mode: live/paper)
position_cycles     -- Open/closed cycles tracking per-cycle peak qty
signals             -- Strategy signals
execution_plans     -- Plan envelopes (brackets, trailing stops, manual)
execution_plan_checkpoints -- Materialized plan state snapshots
execution_plan_decisions   -- Per-tick plan decisions (audit trail)
execution_plan_decision_outbox -- Durable retry state for plans.decisions fanout

-- Trade runtime (durable command path)
trade_commands              -- Durable trade intent (engine writes before execution)
venue_events                -- Durable venue observations and acknowledgements from executors
trade_projection_checkpoints -- Materialized position/cash snapshots
paired_execution_groups     -- Multi-leg group FSM for arming and compensation
paired_execution_legs       -- Per-leg command binding and signed exposure accounting
paired_execution_halts      -- Durable per-scope halt projection for broken/exposed groups

-- Multi-tenant
wallets                     -- Trading accounts (label, is_paper)
wallet_credentials          -- Per-wallet exchange credentials (Fernet-encrypted)
wallet_operator_scope_grants -- Per-wallet operator scope grants
operators                   -- Operator identities (multi-tenant trade actors)
user_operator_memberships   -- Operator memberships per user
user_trading_caps           -- Per-user trading-caps overrides

-- Symbol management
symbols              -- Symbol identity + versioned attributes (SCD2)
symbol_aliases       -- Exchange-specific symbol mappings
symbol_exchange_capabilities -- Exchange-specific capabilities
symbol_market_data_channel_capabilities -- Per-channel market-data capability flags
underlying_assets    -- Underlying-asset definitions (YAML-sourced)
instrument_underlying_mappings -- Active instrument → underlying mappings
continuous_contract_configs -- Continuous-contract series config

-- Instrument specifications
instrument_specs              -- Trading specifications (tick_size, lot_size, limits)
instrument_order_capabilities -- Per-instrument order-side capability flags
venue_fee_schedules           -- Maker/taker fee schedules per venue

-- Funding + accruals
funding_rates       -- Per-instrument funding rate history (perps)
accrual_ledger      -- Funding / rollover / borrow accrual entries

-- Backtest
backtest_runs           -- One row per backtest run
backtest_events         -- Lifecycle events (started/failed/completed/...)
backtest_signals        -- Strategy signals emitted during a run
backtest_trades         -- Trades minted by the backtest engine
backtest_equity_points  -- Equity curve samples
backtest_results        -- Final per-run metrics
backtest_comparisons    -- Pairing-grouping fingerprint anchors

-- AI Reviews + Delegates
ai_delegates        -- AI delegate principals (PAT-style auth)
ai_reviews          -- Human-in-the-loop review queue rows
ai_review_events    -- Per-review lifecycle audit trail

-- Notifications
alert_events        -- Shared alert history
alert_deliveries    -- Per-device delivery attempts
device_alert_prefs  -- Per-(device, alert_type, scope) preferences
notification_devices -- APNs tokens and separate Android FID bindings
android_push_configurations -- Active/disabled revision head and retired configuration tombstones
user_alert_defaults -- Per-user fallback alert preferences

-- System
users               -- User accounts
user_active_tokens  -- Active JWT inventory (revocation)
settings            -- Settings (encrypted)
user_login_events   -- Authentication event log
process_runs        -- Background process execution records
control             -- Audit log (commands, auth events, mutations)
telemetry           -- High-volume operational events (toggleable)
```

### Migrations

Alembic manages migrations:

```bash
snapper db-upgrade    # Apply migrations
snapper db-downgrade  # Rollback
```

## Trade Runtime

The trade runtime always uses the durable (outbox-driven) dispatch
path. `TradingEngineService` writes `TradeCommand` rows to the
database; `OutboxDispatcher` polls the table and publishes undispatched
commands to ZMQ. Executor `VenueEvent` writes are fail-closed for
pre-acceptance events — a failed persist raises before the executor
acknowledges the venue event. Once the venue has accepted an order
(returned an order id), a failed `order_accepted` persist no longer
aborts the flow: it is logged CRITICAL, the entry is flagged
`accept_event_pending` and queued, ACCEPTED is still published (the
venue state is the truth), and the executor's recon loop retries the
durable write each cycle until it sticks — probing for an existing
row first, so a timeout after a committed write cannot insert a
duplicate accept event.

Fresh ordinary, compensation, and atomic leg-flatten commands require an
explicit nonblank string `wallet_public_id` before the repository opens a
session. The coordinator drops signals with missing or blank wallet strings
before creating an engine or persisting a paired group, then continues
receiving signals. These checks preserve nonblank identifier spelling; they
do not validate UUID syntax or repair historical wallet data.

`trade_commands` rows are a fold of the `venue_events` truth plane.
The coordinator's per-exchange `ReconciliationLoop` folds each active
command's venue events into a durable status advance through a
lifecycle CAS (`advance_trade_command_lifecycle`): the first accept
supplies `acked_at` and the exchange order id, the max cumulative
fill decides partial-vs-filled, and the last terminal-class event
maps to the terminal status. The fold is rank-monotonic — a command
status never regresses, so duplicate and out-of-order events collapse
idempotently. A later accept or fill supersedes an earlier REJECTED
(rejections are legally retried by the outbox, and a resurrection
pass restores durably-REJECTED rows whose live venue evidence
postdates the rejection); other terminals are never resurrected. The
fold covers create/submit commands past the outbox's territory
(`created` rows stay the outbox's), and stale-command reporting is
scoped by evidence: an aged active command with zero venue evidence
WARNs, unknown-only evidence reports INFO, real evidence is silent —
the fold advances it. Cancels keep the legacy stale WARN because they
share the original order's cid. Coordinator-side reconciliation scan
failures are recorded only against known or last-seen real shard keys
owned by that coordinator. Executor heartbeat venue-health metadata
can also halt known real shard keys for an exchange/wallet scope and
drop new cold-path signals for that scope. When the executor reports
`venue_health_recovered`, the engine releases only that venue-health halt;
a shard halted for any other reason stays halted. A halt applies at once.
It is released only after one executor session has reported recovery for
ten seconds, without a new halt or a silence longer than three seconds.
Reports older than 30 seconds, or read while the engine is behind its
message queue, do not count.

Kraken Futures startup recovery and periodic reconciliation use the independent
[native inventory lifecycle](order-execution.md#native-inventory-observations).
The account observer consumes the same retained position source. Its two
endpoint histories bind original key ownership, fixed purpose and original
clocks under the wallet fence. Unavailable observations never become an empty
book. Durable orders remain parked until their original selected submission
context exists; this read path cannot authorize adoption or financial healing.

The main API coordinator checks Kraken Futures contract observations on
startup and hourly when a Futures wallet, feed, or open live position uses
them. A failed check is retried after 15 minutes. The background refresh uses
the public catalog to renew evidence for known contracts after six hours.
It preserves aliases, capabilities and order state. Missing contracts keep
their existing evidence, and reconciliation still refuses observations that
have reached the twelve-hour limit. For a new installation, first populate
the Futures catalog with `snapper update-kraken-futures-symbols`.

Five order-safety layers sit on the dispatch path:

- **Dispatch max-age TTL** (`TRADE_COMMAND_DISPATCH_TTL_S`, default
  30 s): the outbox CAS-expires a stale `CREATED` create/submit
  command to terminal `EXPIRED` instead of publishing it (cancels and
  replaces are exempt), and the engine releases its in-flight intent
  via a synthetic expired event — an outage backlog cannot fire MARKET
  orders priced off old signals. While the trader refuses orders until a
  restart, `last_error` of the command names that cause after
  `dispatch failed` or the expiry text. The executor-side stale check is
  venue-truth-backed: a found order is adopted, an unverifiable venue
  drops the frame silently (recon resolves it), and only venue-verified
  absence rejects. For a live Kraken order the wallet's send claim answers
  first: without a claim the order never left, and the executor rejects it
  without asking Kraken.
- **Duplicate-submit guard**: before placing, the executor drops
  outbox replays of an already-evidenced `client_order_id` (live
  pending entry, unhealed-accept queue, or a durable venue-event
  evidence probe) — fail-closed on probe failure, publishing nothing.
  A replay whose evidence includes a breaker-open or interlock-blocked
  event instead reruns that terminal disposition (below) so a crash
  between the evidence write and the REJECTED publish cannot strand
  engine intent.
- **UNKNOWN submit state**: when a venue submit outcome is ambiguous
  (timeout, connection drop mid-send), the executor parks the order
  as non-terminal `OrderEventEnum.UNKNOWN` instead of fabricating a
  REJECTED — a false reject would let the engine re-emit and double
  the position. It then verifies against venue truth by client id
  (`find_order_by_client_id`: could-not-check never counts as
  venue-says-no); a found order is adopted, two consecutive
  authoritative absences reject safely, anything else stays parked.
  On Kraken an absence after a lost answer counts only from 60 seconds
  after the failure: Kraken may accept the request until the 30-second deadline
  sent with it, and its clock may differ from ours by up to 30 seconds.
  A reduce-only futures order has no deadline, because a wrong clock must not
  keep a position open. It doesn't wait either, because a second one can't open
  a position.
  Only an error that Kraken itself wrote counts as an answer. An unknown HTTP
  status, a broken connection and a success without an order ID count as a lost
  answer. The engine hears `unknown` with the reason `venue_lookup_running`
  before the first lookup, so its guard can't time out meanwhile. That event
  alerts nobody. If the executor dies during the lookups, the reconciliation of
  the next one settles the order or alerts. An old command that comes again after a restart may have been sent
  until the dispatch TTL ended. For 75 seconds from then on one absence doesn't
  reject it. It stays dispatched, and the reconciliation decides.
  Kraken Futures lists an order only until five seconds after its end, so the
  lookup reads the newest 100 fills of the account as well. It fails when that
  list is full and doesn't reach back to the order.
  The recon loop verifies parked entries each cycle under a per-cycle
  fairness cap with index-based rotation (a large parked set rotates
  through verification rounds instead of starving its tail or blowing
  the cycle's time budget), and the engine holds the in-flight guard
  until resolution.
  An `order_unknown` safety-critical alert (user-scoped, with
  `read:system_status` recipient fan-out for strategy orders) fires while an
  order is parked.
- **Breaker-open disposition**: a submit refused by the venue circuit
  breaker (typed `CircuitBreakerOpenError`) is authoritative
  not-submitted but NOT a venue rejection, and it must not blind-retry
  — the breaker may have closed, and a late redispatched frame would
  place an order the engine no longer tracks. The executor writes a
  probe-guarded durable `order_breaker_open` venue event (which counts
  as duplicate-submit evidence), CAS-fails the command row to terminal
  `FAILED` so the outbox can never re-fetch it, and only then
  publishes REJECTED with reason `circuit_breaker_open` so the engine
  releases intent. Any step failing parks the entry and the recon loop
  reruns the sequence until it completes.
- **Live-trading interlock** (operator kill-switch): every non-paper
  submit reads the durable `live_trading_mode` setting fresh from the DB
  (2 s timeout, fail-closed to blocked) via
  `_is_live_trading_interlocked` (`messaging/executors/base.py`). Only
  `enabled` proceeds; `halted` and `reduce_only` both block (`reduce_only`
  currently differs from `halted` only in the observability reason), and an
  unreadable, missing, or unrecognized mode
  blocks as `live_trading_mode_unavailable`. Paper venues always pass. A
  block runs a redispatch-safe disposition mirroring the breaker-open
  path — a durable `order_interlock_blocked` terminal event, CAS the
  command row to terminal `FAILED`, then publish REJECTED — so a frame
  replayed after the mode later flips to `enabled` can never execute.

The executor also gates order-type vocabulary before any venue send.
The durable command plane (`trade_commands`, `OrderRequestData`)
speaks the CORE vocabulary (`market`/`limit`/`stop`/`stop_limit`);
one shared venue-request builder
(`_exchange_order_request_from_core` in
`messaging/executors/base.py`, used by both the submit path and
ghost-adoption row repair) translates it to the venue wire
vocabulary (`stop-loss`/`stop-loss-limit` for the stop types). A
command whose order type has no wire mapping, or a stop-typed
command without a `stop_price` trigger, raises inside the builder —
before the network call, so the order is provably not placed — and
the submit path's definitive-reject branch publishes REJECTED and
writes the durable `order_rejected` venue event instead of letting a
half-formed frame reach the venue.

Spot (Kraken) `create_order` is additionally excluded from blind
network retry — an ambiguous network failure may have placed the
order, and Kraken's `cl_ord_id` dedupe covers only open orders, so a
blind retry of a MARKET order could double-place. The 429 rate-limit
retry is kept (an exhausted 429 is a definitive venue-side rejection).

Executor startup recovery emits corrective fills instead of silently
re-baselining: the old recovery seeded fill tracking from the venue's
current cumulative, so every fill that landed while the executor was
down became invisible to projections forever. Recovery now reads both
truth planes per order — the durable `venue_events` fill rows and the
`executions` log (rows exist only for successfully published fills) —
seeds the committed/durable watermarks from what each plane proves,
republishes recorded-but-unpublished fills under their original exec
ids (idempotent — the engine, checkpoint replay, and the executions
insert all dedupe by exec id), and emits the remaining venue-ahead
gap as a recon corrective with a deterministic id, so repeated
restarts and publish retries converge instead of double-applying.
Orders that went terminal during the downtime get their fill gap
healed before the terminal event is projected; orders the venue
cannot verify at startup are parked with DB-derived seeds and retried
each recon cycle. Fills without a venue exec id are never
republished — they dedupe on an identity-shaped fallback key shared
by the live engine and checkpoint replay, count toward the committed
seed as already shown, and the durable rows heal a coordinator that
missed them at its next restart. This class is shrinking: Walutomat's
cumulative polls now stamp deterministic `wal-{oid}-c{basis_units}`
exec ids on every emission (the disappeared-order terminal upgrade
gets a `-t` suffix so a same-cumulative status upgrade is never
identity-dropped), so only rows recorded before that carry no id.
Operator notes are in [`docs/operations.md`](operations.md)
"Recovery-time corrective fills".

The `TraderCoordinator` class acts as the trade runtime coordinator
and integrates `TradeService`, which owns command lifecycle, position
and cash together as one read model. It spawns the outbox dispatcher (when a
`SQLAlchemyRepository` is wired) plus per-exchange reconciliation
loops that drive the trade-command lifecycle fold and feed the
circuit breaker. Canonical `Order` and `Execution`
rows are persisted on the exchange/executor path.

The coordinator completes startup recovery before accepting signals and owns
the lifetime of its receive and background tasks. An unhandled receive,
message-validation or handler failure ends the owning run with the original
error. Unexpected normal completion of the required receiver also fails the
run; normal completion of an optional worker is allowed. If multiple failures
are observed together, a receiver error takes priority, followed by other
worker errors in creation order. Existing message-specific refusal paths,
such as dropping a blank wallet identifier, retain their normal behavior.

Stop and failed startup both await owned-task cleanup before releasing the
coordinator's private ZMQ contexts with zero linger. Partially created workers
and sockets are included. A secondary teardown failure does not replace the
original operational error or cancellation, and repeated stop does not retry
a failed context destruction. Shared repository resources remain owned by
their application lifecycle. This supervision adds no signal replay or
listener-only restart; configured process supervision still decides whether
to restart a failed coordinator.

Each process launch constructs a fresh coordinator instance. An instance accepts
one start; concurrent or repeated starts are rejected. Calling stop before its
first start remains supported and does not skip cleanup of resources acquired
by that later start.

Multiple `TraderCoordinator` processes can run against the same DB
+ broker with deterministic SHA-256 shard partitioning via
`snapper.core.partitioning.ShardOwnership`. Each coordinator owns
`~1/N` of the `shard_key` set; signals, venue events, recovery,
outbox dispatch, and reconciliation all filter by ownership so no
two instances process the same shard. Default `--instance-count 1`
is byte-identical to single-coordinator behavior. Scaling to N≥2
requires PostgreSQL: the coordinator fails fast (`ValueError`) at
startup when `instance_count > 1` on a SQLite backend, because
`SELECT ... FOR UPDATE` row locking — which the money-path DALs
depend on — is a no-op there. See
[`docs/operations.md`](operations.md) for the systemd template
recipe and scale-up / scale-down / crash-recovery procedures.

Checkpoint recovery resolves wallet-aware shard keys from
`wallet_credentials` at the checkpoint's `checkpoint_at` timestamp
before falling back to the boot-time `wallet_short` cache. This keeps
rolling restarts and credential rotations from recovering old
`.w{wallet_short}` checkpoints into an empty or stale wallet scope.

Startup verifies execution aliases against every durable fill observation before
initializing engine deduplication. Each alias must identify exactly one fill with
consistent native identifiers, order lineage, scope, timestamps and economics.
The checkpoint and replay must represent the same complete set of fills; unknown
or ambiguous aliases, missing fills and either alias set reaching the 10,000-entry
dedup bound refuse certification. Only after the exact economic and metadata
digest also matches does recovery adopt replay's complete alias set. Live shadow
writes resolve both native aliases from the committed fill in the same order and
wallet scope before checkpointing, without adopting aliases of future fills.
When a publication omits the native exec identifier, the engine uses a uniquely
proven durable native alias before deduplication so restored trade-only fills
cannot be booked twice. Watermark lookup retains the original publication.
Missing durable evidence for a positive live fill also refuses certification.

An instrument's `spot_margin_rollover` schedule describes its margin capability;
unlevered spot holdings do not accrue rollover. Live Kraken spot financing costs
require native ledger postings. The coordinator skips schedule-based rollover
both when scanning an engine and before applying an individual boundary, so a
closed margin lot, a fill-derived residual or a concurrent close cannot create
another authoritative internal charge. No quantity threshold applies. Financing
cost in the position model requires native rollover accrual ingestion. Live
Kraken Futures also skips model accruals at both entry points. Actual Futures
funding comes from the exchange account ledger.

The P&L timeline charges a live Kraken spot position the rollover fees that
Kraken itself posted. Nothing is stored for this: every accrual read projects
the `rollover` rows of `venue_ledger_entries` into accrual rows
(`native_rollover_accruals.py`), under these rules:

- The cost of a posting is its fee minus its amount, in the posting's asset and
    at the posting's own ledger time. `ZEUR` and `EURC` count as EUR one to one,
    as in `margin_ledger_replay`. Any other asset takes its canonical ticker,
    so `ZUSD` is USD and `XXBT` is BTC, and converts like every other accrual.
    A `collateralconversion` posting beside a rollover moves cash between two
    balances of the account and is not charged.
- A posting counts for a knowledge horizon from its `observed_at` on, within
    the same time bounds as an `accrual_ledger` row.
- The posting's `refid` is Kraken's ID of the trade that opened the position.
    The current execution of the same account that carries this ID in `exec_id`
    names the instrument through its order. A posting that no such execution
    explains, or that executions of more than one instrument explain, is
    unassigned: it is charged to no instrument and enters no total.
- For a live Kraken spot rollover only these postings count. A schedule
    estimate that an earlier release stored in `accrual_ledger` for such a
    position is never read by the timeline, at any knowledge horizon. Paper and
    backtest, other venues and other accrual types read `accrual_ledger` as
    before.
- The accrual prefix fingerprint of an opening checkpoint covers the charged
    postings. Each has an identity derived from its content and larger than
    every 64-bit row ID, folded into the existing count, sum, maximum and latest
    timestamp, so the stored certificate keeps its format. A posting or an
    opening fill that becomes known late for a minute at or before the
    checkpoint changes the fingerprint, so the checkpoint is not resumed and
    the series is replayed from the anchor.

Only an account whose reconciliation method is `margin_ledger_replay` stores
ledger postings. Any other live Kraken spot account has none, so its timeline
shows no rollover cost. The projection changes neither `realized_pnl` of the
position model, nor reconciliation, nor the live loss guard, and it does not
rewrite stored P&L samples.

Live `margin_ledger_replay` adds a staking reward to the expected balance as a
credit of its own, once its running balance fits. It never becomes a leg of a
fill, so it cannot stand in for a missing one.

Live `margin_ledger_replay` accepts proven four-hour charges in ZEUR or in EURC
with a conversion that allows up to 10% deviation from the opening price for
the traded coin. Earlier closes consume openings in FIFO order. Each charge
requires positive remaining quantity on the opening named by its reference at
the ledger timestamp in every possible order of simultaneous openings. Replay
checks a charge before a close at the same timestamp. A simultaneous opening
survives in every order if earlier closes consumed less from its group than
the opening's size. The cap remains 0.04% of the original opening
cost plus one posting unit. Kraken describes the margin extended as the fee
basis and leaves the calculation after a partial close unspecified. [Kraken margin fee guide](https://support.kraken.com/articles/206161568-what-are-the-fees-opening-and-rollover-for-trading-using-margin-)

Kraken spot accounts whose active method is `margin_ledger_replay` persist
private `Ledgers` and `TradeBalance` evidence on the account observer's own
cycle. The observer targets 200 seconds between starts for these accounts,
including settlement time, with at least five seconds between attempts.
Other methods retain the usual 240-second delay after each poll.

If Kraken books several private taker fills under one ledger reference, the
observer can compare both `QueryOrders` consolidation views and validate their
members with `QueryTrades`. It stores the verified membership in
`kraken_spot_trade_group_evidence` under the exact account and credential revision.
The original balance cut and private execution records remain the source of the
comparison. Later rollover charges still require their own ledger evidence.
Reads use the executor's Kraken client, private REST
lock, nonce and call counter. Each pass reserves one point for `GetApiKeyInfo`
even when the Kraken account ID is cached, one point for `TradeBalance`, and
budget for at most two `Ledgers` calls. A timed-out page can be retried once
with the same bounds and token if the capture remains current, enough time
remains, and there is a second call within that budget. The timed-out read
uses its reserved points. If the retry loses its remaining time while waiting
for private REST, the observer skips it before sending and charges no additional
points. The shared per-key limiter charges actual calls and applies the
configured Kraken account tier. Observation gives order
submissions and busy private REST work priority. An open resting order
alone does not pause collection.

Postings append to `venue_ledger_entries` with uniqueness on
`(wallet_public_id, exchange, mode, venue_ledger_id)`. A confirmed
`venue_ledger_cursors` checkpoint advances to the frozen window's end only
after a valid page without a continuation token. Each new window ends 60 seconds
before the observer's pass start, rounded down to a whole second. This delay
gives recent postings time to become visible and is a local observation policy.
The observer defers reads until that cutoff
reaches the original reconciliation boundary or the end of a frozen window
it needs to resume. Stage 1 must wait for a later settled receipt whose end
covers the cutoff it needs to prove. The next window includes the last confirmed
second. The collector reads one extra lower second when needed
because Kraken's native `Ledgers` start is exclusive. It retains this overfetch
in the receipt but excludes it from newly accepted postings.

A resumed pass reuses the same bounds and opaque token for the same Kraken
account and loaded credential revision. An invalid or repeated token,
inconsistent page, or changed stored posting on any native pass records
`ledger_cursor_gap` and restarts the fixed window while preserving confirmed
coverage. Unfinished legacy offset walks restart at the original reconciliation
boundary. A different account or credential rebuilds coverage from that boundary.
`ledger_permission_missing` stops automatic retries for the denied credential
revision. A new revision may retry a native denial. Legacy unscoped denials
still require the owner to reset the cursor evidence after granting permission.

The same transaction appends a receipt to `venue_ledger_window_observations`.
It records the fixed bounds, credential scope, request and response tokens, the
predecessor when resuming, each parsed page's request and completion times, and
its postings before filtering. The native receipt's received count describes
accepted postings in the terminal pass and is zero on other passes. The receipt
format distinguishes a terminal empty page from a pass that received no page.
It preserves conflicting and repeated IDs for independent checks. The stored
`TradeBalance` time comes from the response. The mutable checkpoint and these
ledger receipts are inputs to a separate cut and completeness proof. They cannot
establish account reconciliation on their own. Retained receipts have no
automatic expiration. A pass that stopped with `ledger_backlog` before
accepting any page may have timed out or paused. A fresh root for the exact
same bounds, account and credential can prove that interval independently
when the stopped attempt recorded no progress or links. Both attempts
remain visible. A gap or a competing terminal still prevents certification.

Open-position snapshots retain `vol_closed`, `fee`, and `rollovertm` beside
the existing price fields. A partially closed row keeps the existing position
refusal.

The executor publishes the ordinary snapshot before it attempts the cash
comparison. It watches for order activity from before the first account read.
A stable execution watermark, current method and key, and a fresh account
observation allow it to retain a private capture. This includes raw
`BalanceEx`, `TradeBalance`, open orders and open positions. A capture requires
a flat account without credit or open orders. The executor waits 61 seconds
after capture, outside the wallet transaction, before requesting the settled
ledger window. If an order interrupts the capture, a new order watch can still
allow the ordinary ledger pass. A restarted executor cannot promote the old
pending reading. It can expire abandoned candidates for audit.

Only the executor that captured the reading can present its pending ID with
the corresponding terminal receipt. The writer verifies the dated loan
observations and continuous ledger history. A first accepted capture establishes
the opening. A later one can compare balances, local fills and postings with
the native Kraken asset and pair metadata already loaded by the client.
Skipped attempts preserve an earlier verdict while it remains authoritative.
Conflicting private totals, a failed no-credit or flat-account check, and
unsupported postings instead replace it with an incomplete evaluation.
This write uses the same one-second wallet lock budget as a certified result.
Replaying a committed observation generates no new publication or drift event.

The initial opening needs two independent loan observations within the previous
24 hours. Once a verified interval reaches six hours, a new `matched` result
can promote its closing cut to the next opening. The wallet writer stores the
result and the opening transition in one transaction. It locks the execution
and correction scopes before pinning the native ledger cursor. A concurrent
correction therefore cannot pass between validating the source and publishing
the checkpoint. An incomplete result, mismatch or replay never advances it.

The transition reuses the original cut and links it to the preceding opening
and its matched certificate. Each new comparison verifies the inherited
intervals and continues from that exact receipt, with the same credential and
dated loan observation. The original observation time stays fixed across
the 24-hour boundary. The comparison cannot attest to the current absence of
external debt. A new credit liability, an unsupported posting, a gap in
coverage or a revoked source prevents continuation.

A lasting refusal can lead to a new independent opening once the newest stored
result for the current opening is `incomplete` with a lasting reason. Two fresh
loan observations must follow both the previous opening cutoff and any blocking
postings, and every local fill since the first look must have its matching
native Spot legs. The writer verifies continuous clean history from the first
look, checks the current Kraken balances, and repeats those checks under the
wallet fence. The refused interval stays incomplete. A retained mismatch against
the opening or unresolved drift requires operator review. Transient refusals
leave the current opening in place.

Transfers and borrowing require evidence outside this comparison. A trade with
leverage is compared if its position starts flat and ends flat in the interval
(whether opened or closed in one fill or in several fills). Its fee and result
have to agree with Kraken's rows, and what Kraken took to pay for them has to
agree with the price of the trade.
`margin_round_trips.py` names every other shape, and each of them is refused.
A standalone snapshot cannot replace a settled capture.

An asset in `BalanceEx` that is not in the asset catalogue counts as absent
only when its total, reserved `hold_trade`, and any reported `credit` or
`credit_used` fields are plain unsigned decimal zeros; nonzero, incomplete, or
malformed rows not in the asset catalogue, as well as any posting or execution
in such an asset, refuse with `unknown_asset`. Futures-wallet result rows
written to the shared Spot ledger (`derivativesfuturestrade`,
`derivativesfundingratechange`, and `derivativesflexconversion` with empty
`subtype` and `currency` asset class) do not move Spot cash and are excluded
from Spot posting classification, quiet-band timing, opening balance
cross-checks, interval cash replay, and late-posting invalidation, while
remaining part of version, overlap, stored-row, and manifest completeness
proofs. Any other shape and cross-wallet transfers
(`derivativescrossexchangetransfer` and `transfer`) remain refused.

PR 1 retains all ledger postings; it introduces no deletion or retention job.
Before deployment, estimate daily rows from DB-only account fill counts as
approximately two postings per fill plus margin settlement/fee postings and six
rollover postings per continuously open position per day (a four-hour interval).
Measure bytes per stored row and index overhead after observation begins; no
private Kraken probe is needed for sizing. A window larger than the pass budget
remains explicit backlog with its completed cursor unchanged. Deployment requires
the owner's specific approval for this new persistent write class and a tested
migration backup restore. None of these rollout gates changes reconciliation.

Paper and backtest schedule models retain their existing paths. The coordinator
still requires consistent durable order or command leverage evidence for every
fill in the current position cycle before modelling margin rollover. Default
engine leverage does not establish financing for manual orders. Unknown or mixed
financing does not authorize a model charge. Historical accruals are preserved
without correction or refund.

Startup retains historical internal spot rollover costs only under an exact,
narrow proof: an untagged shard has one unique, durably proven spot buy, and its
complete current accrual ledger consists of positive rollover rows for that
unchanged position and quote currency. Each amount must equal its recorded
notional times rate. Multiple ledger sessions are accepted only when every charge
amount is bit-identical, finite and positive, so their subtraction order cannot
change the result. Boundaries must be globally unique, and each nonempty session
must have strictly increasing positive sequences and boundaries with nondecreasing
insertion times after opening and no later than the checkpoint. Recovery
forward-subtracts each charge from replay cash and realized
P&L, then compares the entire digest exactly, including position, entry, fees,
turnover, timestamps, watermark and execution aliases. It rechecks the complete
ledger before granting accrual certainty. Any additional difference or incomplete
proof refuses certification. Historical internal charges remain recorded; recovery
does not refund them or rewrite the ledger. Other accrual histories retain the
existing refusal pending a durable accrual watermark.

Recovery is also **gap-aware**. The executor commits a `fill_observed`
venue event BEFORE publishing the fill and inserts the `executions`
row only after a successful publish, so a fill recorded but never
consumed (publish/insert never completed, and not absorbed by a later
cumulative fill) can be stepped over by the scalar
`last_venue_event_id` watermark and dropped. Recovery detects this per
shard by **cumulative coverage** — recorded gross fill quantity
(deduped by venue identity) exceeding the consumed `executions` total
for the shard's orders — which is exact in both the absorption case
(equal totals, no gap) and the true-drop case. A gapped, non-funding
shard is rebuilt chronologically from its durable `venue_events`: a
checkpoint shard overlays only the fill-derived fields (position,
entry, cash, realized PnL, turnover, dedup set, watermark), leaving
command identity and `peak_equity` from the checkpoint untouched; a
shard with no checkpoint is rebuilt from scratch. A dedicated
venue-plane pass discovers shards with recorded fills that the
execution-replay pass never visits (it early-returns on an empty
`executions` table). Funding (futures) shards are left to status-quo
recovery — a from-scratch replay cannot reconstruct pre-checkpoint
accruals — so the rebuild is spot-scoped.

The coordinator also spawns the **paired-execution guard scanner**
(`PairedExecutionGuardScanner`) as a background task: a DB-only
liveness loop that assembles and arms multi-leg signal groups behind
an arming barrier (no grouped command reaches a venue until every
sibling leg is durably registered), breaks groups that miss their
assembly/fill deadlines, cancels and reduce-only-flattens exposed
legs, projects durable per-scope halts, and completes settled groups.
The guard is dark by default (`PAIRED_EXECUTION_GUARD_ENABLED`
false): live multi-leg emission is refused fail-closed at the
strategy layer, while the scanner's compensation backstop always
runs. Operator surface: `GET /api/paired-execution/incidents` and
`POST /api/paired-execution/groups/{id}/terminalize` — runbook in
[`docs/paired-execution.md`](paired-execution.md).

## Bitemporal Model

Most entity tables inherit `TemporalMixin` which provides `id`,
`public_id`, `timestamp` (bus-time / known_from), and `known_to`
columns. Tables with their own lifecycle, such as token/OAuth inventory,
AI delegate/review/research records, market views and sources, trade-integrity
work items/cursors, and feed-health snapshots, opt out. Inspect the model
base classes before applying temporal repository helpers to a table.

Key concepts:

- **SCD Type 2** — Business-state changes use a close+insert
    pattern: the current row is closed (known_to set to now) and a new row is
    inserted with the updated values and known_to = KNOWN_TO_MAX.
- **KNOWN_TO_MAX** — Sentinel value (9999-12-31T23:59:59 UTC) marking the
    active version of a row.
- **Point-in-time queries** — REST endpoints accept an `as_of` query parameter
    to retrieve the state of data at a specific moment.
- **Helpers**:
    - `where_active(model, at)` — SQLAlchemy filter for temporal queries.
        `at: datetime` is required — no silent default-to-now
    - `where_active_now(model)` — convenience for operations that genuinely
        mean "current state" (auth login, heartbeat). Not a shortcut for
        skipping `as_of` threading
    - `close_and_insert()` / `close_and_insert_sync()` — Repository helpers
        that atomically close the current row and insert a new version

### Batch atomicity guarantees

True SCD2 batch writes (`upsert_candles`, `upsert_market_snapshots`) and
single-row close+insert methods (`revise_*`, `close_and_insert`) commit as
all-or-nothing transactions. The pattern is:

```python
async with self.session() as s:          # opens a transaction
    for row in rows:
        # SELECT ... FOR UPDATE the active version
        # UPDATE close (set known_to = bus_time)
        # s.add(new row)
    await s.commit()                     # single commit
```

If any row in the loop raises (IntegrityError, serialization failure,
connection drop, `await` cancellation), the transaction aborts and
**no** close/insert pair from this batch lands in the DB. The batch
must be retried in full; there is no partial-progress mode.

`upsert_candles` batch-loads existing versions for unique
`(instrument_public_id, timeframe, open_at)` keys before closing and
inserting rows. If the incoming batch contains duplicate candle natural
keys, those rows keep the sequential close+insert path because an
earlier row in that group can create the version a later row must close.
Lookup batches are chunked to stay below SQLite parameter limits.

Native minute catchup validates the entire response and checks for missing
minutes and correctable zeros once each across the window. It reuses the two
results only for that attempt. If an interrupted strategy hour needs a write,
the attempt commits just that hour's available source minutes and notifies the
repair worker. This leaves the shared identity gate free for the hourly repair.
A closed hour takes priority while it can still be announced and has a gap
or a correctable zero. If it needs no changes, a second break in the open
hour can take priority immediately. Other passes commit remaining candidates
newest first in independent chunks of at most 100 minutes.

Both preflight checks run outside the publisher's local identity gate.
For one PostgreSQL series, these lookups match the instrument and timeframe
and bind the exact opening times as one array. Explicit time bounds still
allow partition pruning. Mixed series retain exact key triples. The
gate orders candle identity choices inside the publisher; the database writer
fence orders concurrent candle writes. A replay with no absent minute, no
correctable zero and no pending publication identity takes neither the local gate
nor the database writer fence.
Pending identities still require the existing writer-fenced canonical readback,
including recovery after an unknown commit acknowledgement.

Each missing-only transaction repeats its authoritative all-history absence proof
in one set-based `INSERT ... SELECT ... RETURNING`. PostgreSQL uses typed arrays
with `unnest`, bounds the absence check to the batch's instruments, timeframes
and `open_at` range, disables JIT and forces custom plans before locking so
daily partitions prune at plan time, and retains the recursive
`SHARE ROW EXCLUSIVE` fence, READ COMMITTED requirement and bounded lock timeout
to serialize against live `upsert_candles` writers and canonical identity
lookups. SQLite uses typed candidate values and its existing empty-update writer
reservation so caller rollback remains effective.
Catchup explicitly defers while live writes are queued, in flight or recovering,
then retries on its bounded scheduler cadence. A catchup insert or correction
that hits a lock timeout (SQLSTATE 55P03), usually on its writer fence, is
reported as a deferral as well: the timeout rolls back that write's whole
transaction, so nothing committed. A lock timeout in a later step, after a
commit, stays an error. If an earlier chunk committed before
a later failure or deferral, repair still reads the complete committed minute grid;
partial input never proves a complete higher-timeframe candle.

Catchup corrects false zeros before filling gaps, in every window.
The independent repair worker can announce a window as soon as the last gap
closes, so deferring a correction must leave the gap open. The missing minutes
of that batch then wait for the next pass too.

A false zero is a current flat synthesized minute with zero volume and zero
trades whose native row reports
trades and was acquired after the zero version became known, and whose history
contains no version with a source other than `synthesized`, a nonzero volume, a
nonzero trade count or an unknown trade count. The correction runs in its own
owned transaction: it takes the same writer fence (`BEGIN IMMEDIATE` on SQLite),
repeats the proof, closes the zero by its exact version and inserts the native
row under the zero's public ID. An `as_of` read for a time when the zero was
current still returns it. Scheduling repairs then creates a new pending repair
object for each complete window containing a changed minute; an attempt
associated with the previous object cannot clear the new request. Known
limitation: if catchup corrects a minute while the live aggregator is still
building its window, or has sealed it but not yet authored its live output,
that output retains the zero's contribution. A later catchup change can queue a
historical repair once all source minutes for that window are committed; the
stored synthesized candle is corrected only after that repair commits.

A feed break, including a Kraken SDK reconnect, voids every higher-timeframe
window that was open at that moment, so the live roll-up never publishes it.
In trade-built mode the interrupted minute itself counts as lost, so a break in
a window's opening minute voids that window too.
The break itself queues a historical repair of each voided window for the
moment the window settles. Kraken Spot in trade-built mode runs due repairs in
batches of up to four groups, checking the queue again after each batch.
The repair loop yields between batches while ready work remains and applies
the debounce delay to individual event-driven retries during that backlog.
Each ready window gets one attempt per round. Within the round, recent voided
strategy windows go first, followed by other recent voided windows in expiration
order, then the remaining repairs in queue order. Kraken's native OHLC catchup
supplies the missing minutes and uses the same running-strategy cache alongside
the five configured priority symbols. Exact strategy subscriptions go ahead
of up to five additional prefix matches, with room for fair work. Catchup
requests stay serial and paced. Every request of a sweep covers the longest
window of one native response, 719 minutes, so the minutes lost in a restart are
still requested for the last symbol of a sweep that takes hours. During a sweep,
newly known strategy symbols move ahead of the remaining roster. A reconnect queues a paced replay whose
requests cover the interrupted minute once it closes. Each pending replay
can trigger one background cache refresh before the usual one-minute
deadline. The sweep keeps moving while the minute is open, the refresh is in
progress, or the cache is empty. An empty roster or a due replay with no
eligible strategy symbols clears the pending replay, so the next break can
refresh again. A failed refresh keeps the previous cache.
When the Kraken SDK reconnects, it re-sends its cached public subscriptions
one at a time, paced to stay under Kraken's message-rate limit. With a large
roster this replay takes many minutes, and each stream stays dark until its
own subscribe is re-sent. The replay therefore re-sends the streams of the
priority symbols and of the symbols running strategies read exactly first;
the rest keep their cached order.
A trade stream can also go dark without a reconnect. Kraken Spot re-subscribes
a silent trade stream after the stale threshold of 5 minutes when the symbol is
one of those same symbols and its stream delivered trades in at least 48 of
the 60 minutes before the silence; every other trade stream, including a listed
one that is quiet, new or never streamed, waits 30 minutes, for which a long
silence is normal. A replayed subscription keeps that activity history, and
a fresh subscribe starts it over. A timely `Already subscribed` reply to
the first Spot trade probe preserves the candle builder's history when the
connection, symbol and request ID all match. Until confirmation, the stream
cannot supply flat candles. The usual backoff paces a stream that stays dark,
and a stream waiting for its
re-subscribe is not re-sent. In native candle mode the strategy roster is not
refreshed, so the list normally holds the priority symbols only.
A deferred or transiently failed replay request gets one paced retry after
the first attempts, and such a roster request gets one more visit after the
whole roster. A regular pass gives deferred or timed-out strategy
requests one paced retry after the other selected symbols, within the same
pass deadline. Reconnects during a replay coalesce, and the sweep advances
the roster before another replay. One follow-up full sweep revisits symbols
already passed before a reconnect. The publisher refreshes the cache in the
background every minute when needed and retries failed reads after 10
seconds, logging once per outage.

Once a recovery commits, the stored row is published once on its ordinary
candle topic if it closed less than one timeframe and less than 15 minutes ago.
A failed send or a still incomplete source grid can retry every 15 seconds
within that limit. A catchup commit that proves the window's full minute grid
makes the repair eligible again without shortening settle or lock deadlines.
Other historical repairs stay silent on the bus. The frame's `timestamp` is the
publication time, so a consumer can measure how late the bar is against the
window's close. Pending recoveries are local to the publisher process and are
lost on restart.

Append-only batch writes do NOT use the SCD2 close-insert pattern and
split into two shapes:

-   `upsert_trades` delegates to the dialect-aware `_upsert_batch`. On
    native dialects (SQLite / Postgres) it uses `INSERT ... ON CONFLICT DO
    NOTHING` in a single `s.execute` — atomic per-batch, and duplicates are
    silently skipped. On the fallback row-by-row path it wraps each row in a
    `begin_nested()` SAVEPOINT; successful rows stay in the outer
    transaction and are committed at the final `await s.commit()`, while
    rows that hit `IntegrityError` are skipped. This trades all-or-nothing
    for conflict tolerance.
-   `upsert_ticks` issues a Core bulk insert via
    `session.execute(insert(Tick), list(rows))`. The function has
    two branches: when the caller passes a `session`, commit is
    external (caller-managed); otherwise it opens its own session
    and commits internally. Atomic per-batch on every dialect — it
    is not routed through `_upsert_batch` and has no
    duplicate-skipping behaviour.

Serialization on the same natural key: on **PostgreSQL**, row-level
`SELECT ... FOR UPDATE` serializes concurrent transactions via MVCC
row locks — a second session waiting on a locked active row observes
the first session's close+insert only after the first commits; both
batches complete without error and produce a clean SCD2 chain.

On **SQLite** (aiosqlite), `SELECT ... FOR UPDATE` is a no-op and the
default transaction mode does not acquire a write lock at SELECT
time — two concurrent tasks can both read the same active
row before either writes. The first writer to COMMIT wins; the second
writer's INSERT then collides on the `public_id` UNIQUE index and
raises `sqlalchemy.exc.IntegrityError`. The final DB state is still a
valid SCD2 chain (exactly one active row, carried-forward `public_id`
preserved, no orphan inserts) — one writer is simply reported the
conflict via exception rather than implicitly serialized. Callers on
SQLite that race on the same natural key must either retry the failed
batch or rely on the single-publisher-per-exchange invariant to avoid
the contention entirely.

**At-scale implication:** under heavy multi-publisher contention on
the same natural key, batches serialize strictly. If a long-running
batch holds the lock for many milliseconds per row, throughput falls
linearly in contention. The current single-publisher-per-exchange
shape makes this a non-issue; revisit if multi-publisher contention
on the same natural key becomes a real workload.

**Non-atomic fallback (`_upsert_batch` row-by-row path):** the
dialect-agnostic fallback (`_upsert_batch` in `data/repository.py`) wraps each row
in a `begin_nested()` SAVEPOINT and continues on `IntegrityError`.
Successful rows are NOT committed immediately — they are held in the
outer transaction and finalised only by the final `await s.commit()`.
This trades all-or-nothing for conflict tolerance — the caller sees
`inserted = N_successful`, not all-or-nothing. Used only for
append-only paths where a duplicate key is a genuine no-op. Never
used for SCD2 close-and-insert.

## Processes

The system manages processes through Process Manager:

- **Core** — Broker, feed publishers, executors, trader coordinator, plan
  executor (required — startup is aborted if any enabled long-running CORE
  process fails to start; the ZMQ-WebSocket bridge is not a managed process —
  it starts with the FastAPI lifespan)
- **Strategy** — Trading strategies
- **Task** — One-time tasks
- **Backtest** — Backtesting processes

Processes can be:

- `long_running` — Run continuously (services)
- `one_shot` — Execute once (tasks)

### Restart watchdog and parking

`ProcessLauncherService` reconciles died processes toward their
desired state with backoff and two restart budgets (consecutive
short-lived FAILED deaths, plus a lifetime backstop; both reset by
healthy uptime). The watchdog drives native subprocesses and
in-process async-task/thread processes through the same machinery —
a died per-wallet executor task is respawned with the same backoff,
budget, and stop-race guards as a native feed subprocess instead of
being finalized FAILED and silently never restarted.

If a native market-data publisher fails to connect to its venue or proxy
at startup, the runner exits with code 75 and the watchdog records a
FAILED run. For a process whose policy allows restarting, the watchdog
retries with base delays of 30, 60, 120, and 240 seconds plus per-process
jitter, keeping each delay below 300 seconds. It logs an ERROR for
operator alerting at attempt 4 and every six attempts thereafter (10,
16, and so on). Other attempts log a WARNING.
The outage backoff resets after more than 120 seconds of uptime. These
failures consume neither restart budget, so an upstream outage keeps the
feed container and its other publishers running while venue health halts
affected trading shards.

When a process exhausts its restart budget, a CORE market-data
publisher escalates to a feed-container restart; any other process is
parked. Parking is level-triggered and visible: `/api/health` reports
ERROR while any process is parked (checked before every other branch,
including the API-only early return and the TTL cache). It also asks
every process that the launcher runs for its own state, so an executor
that has been starting for more than a minute shows as ERROR. For parked
per-wallet executor instances the launcher bursts synthetic ERROR
heartbeats on the instance's own per-wallet heartbeat topic,
re-bursting hourly while parked, so the existing
critical-system-error alert pipeline pages the operator without any
new alert type or topic family. A successful (re)start or a
successful deliberate stop unparks the name; a failed stop or a
failed manual restart keeps the marker.

### Deployment Modes

By default, the FastAPI lifespan starts all enabled processes (all-in-one
dev mode).  Set `SERVER_API_ONLY=true` to skip process autostart -- the
ZMQ-WebSocket bridge still starts, so the frontend receives live data from
a separately-running engine. Useful when broker/strategies/executors run
on different hosts.

**Dedicated feed container (NYSE event-loop split):**
the market-data publishers (Kraken spot/equities/futures, Walutomat,
paper) can be moved out of the FastAPI backend into a separate container
so the API event loop stops sharing one CPU core with five WS publishers
+ their parse/persist work. Under NYSE open burst the shared loop
saturated one core and starved the trade writer (drops); isolating each
publisher onto its own process/core removes the contention.

`PROCESS_AUTOSTART_PROFILE` selects which registered processes a node
autostarts (see `snapper.core.types.ProcessAutostartProfileEnum`):

- `all` (default) — every enabled process (single-container / dev).
- `local` keeps process ownership on one node but skips market data
  publishers, symbol updaters and delegate runners during automatic
  startup and desired-state reconciliation. CORE health checks apply
  the same filter. An operator can still start these processes manually.
- `api` — everything EXCEPT market-data publishers (the backend
  container: broker, executors, strategies, API).
- `feed` — ONLY market-data publishers (the feed container). Set by the
  `feed-engine` CLI command, which launches each publisher as its own OS
  subprocess (`mode=PROCESS`, uvloop) via
  `ProcessLauncherService.start_feed_publishers`. A market-data publisher
  is any registered process tagged both `market-data` and `publisher`.
- `strategy` — ONLY role-STRATEGY processes (the strategies container).
  Set by the `strategies-engine` CLI command, which starts them
  THREAD-mode off the backend loop; the backend excludes them via
  `STRATEGIES_EMBEDDED=false`.

A market-data publisher is filtered out of the backend's `start_all_processes`
under the `api` profile, and `get_core_health` honours the same filter so a
publisher that intentionally runs in the feed container is not reported as a
missing CORE process on the backend.

The ZMQ broker runs in its own `snapper-broker` container in the compose
split (`snapper broker --xsub tcp://0.0.0.0:7500 --xpub tcp://0.0.0.0:7501`),
so restarting the backend no longer bounces the bus for the feed (and
future strategies) containers. The backend opts out of its embedded
broker via `ZMQ_BROKER_EMBEDDED=false`: the launcher excludes the
`zmq_broker` CORE process from autostart and ownership resolution treats
it as remotely managed (the dashboard hides Start/Stop, so no duplicate
local broker can be spawned). The default (`true`) keeps the embedded
broker for single-container and dev flows. Cross-container wiring uses
two endpoint pairs because ZMQ `bind` rejects hostnames while `connect`
resolves them:

- The broker container receives its bind interfaces as explicit CLI
  flags (`tcp://0.0.0.0:7500` / `:7501`); the `ZMQ_BROKER_BIND_*` env
  pair remains for embedded-broker deployments (empty default falls back
  to the connect endpoints, so single-container behaviour is unchanged).
- `ZMQ_BROKER_XSUB` / `ZMQ_BROKER_XPUB` — the connect endpoints every
  process (backend components, feed publishers, and the egress sidecar)
  dials. All compose services set these to the broker service name
  (`tcp://snapper-broker:7500` / `:7501`).

The broker container is a bare CLI without a ProcessLauncherService: it
emits no `processes.events.summary.*` snapshots, so its only supervision
is the docker healthcheck (TCP probes on both ports) + restart policy —
port liveness IS the health of a single-thread proxy.

Strategies run in their own `snapper-strategies` container
(`snapper strategies-engine`, `PROCESS_AUTOSTART_PROFILE=strategy`):
role-STRATEGY processes start THREAD-mode through the SAME
`start_all_processes` path they used in the backend — boot wallet/grant
scope enforcement, watchdog restart budgets, and parking included. The
backend sets `STRATEGIES_EMBEDDED=false`, which excludes strategies from
its autostart, reports them as remotely managed, and hard-refuses manual
local starts so one strategy can never run twice. The engine keeps the
container a first-class bus citizen with a decision-only
`bus.ai_review_decision` listener (the consult fast path; delegate-offline
and caps fanout stay on the FastAPI server) and a 5s summary loop so the
API's `RemoteSummaryCache` (15s TTL) always sees fresh `coord-2`
snapshots even with zero strategies running. Out-of-tree strategies
register via `STRATEGY_EXTRA_PACKAGES` + `PYTHONPATH` (compose mounts
`./proprietary` read-only).

Alert delivery runs in its own `snapper-notify` container (`snapper
notify`): a bare CLI (no `PROCESS_AUTOSTART_PROFILE`, healthcheck
disabled, SQLAlchemy pool clamped to `DB_POOL_SIZE=2` /
`DB_MAX_OVERFLOW=3`). It subscribes to the source event topics its
notify rules watch (`orders.events.` / `plans.decisions.` /
`system.heartbeats.` / `bus.portfolio_drift_episode` for the default rule set,
plus `admin.scope_revoked`
/ `admin.user_deactivated`), evaluates each rule to mint an
`AlertEventData`, persists it SCD2 (`alert_events` plus one queued
`alert_deliveries` row per active device), publishes an `AlertEventData`
frame on `alerts.{user_public_id}.{alert_type}` for the web live-refresh
bridge, and fans each delivery out to the target user's eligible APNs
or configured Android FID registrations via the outbox-backed `NotifySidecar`
(`application/notify/sidecar.py`). On its 30s retry scheduler, permanent APNs
rejects and HTTP 429/5xx responses keep the 3-attempt limit (`_RETRY_GIVE_UP_AFTER_ATTEMPTS`),
while transient network-class outages (DNS, connect/proxy, timeouts, and
aioapns `MaxAttemptsExceeded` without a non-network/SSL cause) retry with
exponential backoff capped at 15 min until the delivery's `expires_at`
(default 6 h from creation) before marking `failed`. APNs sends enforce a 30s
per-attempt timeout so a stalled transport call cannot wedge the sequential
retry loop, and queued rows whose device registration or routing eligibility
disappears transition to terminal `unregistered` or `cancelled_scope`. Because
a 30s send timeout can fire after APNs already accepted the HTTP/2 request
before the response returns, the delivery stays `queued` and a subsequent retry
can duplicate the push (collapsed per `thread_key` via `apns-collapse-id` when
present). Each queued APNs delivery runs fresh scope revalidation and deadline
checks, then atomically verifies the active queued row, current device
registration, that device's routing preferences, and user alert defaults (under
`REPEATABLE READ` on PostgreSQL and `BEGIN IMMEDIATE` on SQLite) in the same
repository transaction that allocates the attempt (`admit_and_charge_apns_delivery`),
followed by a fresh deadline check immediately before `ApnsClientPool.send`;
refusal writes carry the observed SCD2 version ID and `attempt_count` so a stale
worker never closes a newer attempt or schedule rewrite, and repository admission errors
leave the delivery `queued` without charging an attempt. A drain or retry batch
prefetches events and
recipient languages for queued APNs rows only (skipping `provider='fcm'`
rows). Outage window tracking is scoped per APNs environment (`sandbox` vs
`prod`). Recovery
waits for in-flight retry scheduling in that environment before taking the
backlog. Provider outcomes are ordered by observation in the sidecar, so a
wall-clock adjustment cannot cause a later success to be ignored. Backoffs
observed after that success stay tracked for the next recovery. Advancing
retries on recovery is best-effort. It retains the 256 most recently delayed
deliveries in each environment and skips expired entries. Recovery advances
only the attempt that saw an outage, preserving backoff from later attempts.
Other deliveries keep their persisted schedule, which can be an expiry check
when the backoff reaches the TTL. Startup outbox drain honours persisted
`next_attempt_at` backoff while expiring APNs rows past TTL independently of
whether an APNs sender is enabled.
The same process owns a guarded periodic recovery
scanner for sentinel-current open portfolio-drift episodes. An eager pass
at startup and later
`PORTFOLIO_DRIFT_RECOVERY_INTERVAL_SECONDS` ticks rebuild the exact Stage 1
owner page when its source bus frame was lost. Bus and scan inserts take the
same transaction-serialized `(user_public_id, drift.<episode_public_id>)`
claim, so only the winner reaches web and provider fanout. The same pass pages
`read:system_status` users once per filled live wallet order that has not closed
10 minutes after Kraken reported it. The scanner never writes
episode, reconciliation, position, order, rebase, or trading state. Its
`apns_*` settings are read from the database. Optional Android sender configuration
comes from one encrypted `android_push_credentials` setting. It defaults to off and preserves
APNs payloads or registration semantics. See [Android push](android-push.md).

`NotifySidecar.start` supervises separate receive and retry workers. A retry
failure, or an unexpected worker exit before shutdown, ends the owning run
even while receive or dispatch is blocked. Shutdown cancels and awaits the
owned workers and stops the recovery scanner. An existing failure or
cancellation remains primary if ordinary cleanup also fails; repeated stop calls
after teardown do not repeat scanner cleanup. Ordinary failures propagate through the
CLI to the compose `restart: unless-stopped` policy. The outbox drain on the
next start recovers queued deliveries left behind, using the existing delivery
and retry rules.

Before each APNs call, the repository allocates and commits the next attempt
number while replacing the exact active queued delivery version. A competing
writer that replaces the selected version before its conditional close prevents
that allocation from admitting a send.
Retry scheduling preserves the committed counter and requires the caller's
attempt number to match the active row. A delayed result from an older attempt
therefore cannot overwrite a newer attempt's retry schedule. Reapplying a schedule
after a stale timestamp requires the selected attempt to still be unscheduled
when its version is closed. These guards do not provide exclusive ownership of
an in-flight send or exactly-once delivery.

Android outbox rows additionally retain immutable registration/configuration/binding
IDs and an expiry fixed at allocation plus 24 hours. Fresh user, registration,
configuration, scope and preference checks precede sending, including after OAuth
acquisition. All FCM terminal outcomes compare the charged attempt count, so an old
worker cannot cancel a newer attempt. Retries respect the original expiry and a
three-attempt budget, including attempts charged before admission fails. FCM sends
only opaque data hints; private content waits for foreground authentication.
The persisted active/disabled configuration revision prevents stale activation after
a disable, while retired configuration UUIDs can never reactivate.

`DB_POOL_SIZE` / `DB_MAX_OVERFLOW` clamp each publisher subprocess's
SQLAlchemy pool (PostgreSQL only). `get_repository` caches one engine per
process, so splitting publishers across processes otherwise multiplies the
default pool (5 + 10) per process toward Postgres `max_connections`. Keep
`count(publishers) * (DB_POOL_SIZE + DB_MAX_OVERFLOW) + backend pool` under
the server's `max_connections`.

Deploy notes (see `docker-compose.yml` `snapper-feed` service):

- Bring up the backend (`api`) and feed (`feed`) together. A partial
  `docker compose up snapper` with the `api` profile but no feed container
  stops all market-data ingest, so deploy both atomically.
- The broker's bound endpoint is seeded into its DB process-config
  `parameters` by registry sync on a fresh database. With the dedicated
  `snapper-broker` container that row is inert: the launcher never starts
  the excluded process (`ZMQ_BROKER_EMBEDDED=false`) and the broker
  container reads only its CLI flags — no row surgery is needed on
  existing deployments. (Embedded-broker deployments keep the old rule:
  a stale `tcp://127.0.0.1:7500` row must be re-synced or cleared.)
  In multi-instance deployments only coordinator instance `0` runs this
  replicated registry sync; non-zero instances skip it during FastAPI
  lifespan startup to avoid racing the same temporal `Setting` rows.
- **Egress routing (`infrastructure/network/egress_*`)** — Outbound
  exchange traffic is split into two classes by an `EgressIdentity`
  (`egress_context.py`) carried on a `ContextVar`: its `traffic_class` is
  `public` for market-data style traffic and `private` for authenticated
  executor traffic. Executor client lifecycles enter an `egress_identity(...,
  traffic_class="private")` scope (`executors/base.py`), so private traffic is
  direct-first and never traverses the public allow-list. Private idempotent
  REST reads and the next private WebSocket reconnect may use
  `private_fallback_route_id` when direct is unavailable; private REST
  mutations on Kraken remain direct-only. Kraken and Walutomat public traffic uses
  `snapper-egress` SOCKS5/WireGuard routes. The pool prefers exchange pins,
  then considers other healthy VPNs. A public request with no eligible VPN
  receives a typed refusal, and feed startup and Kraken SDK reconnects wait
  in-process. The API loads its pool from `egress_pool` and publisher
  subprocesses load their own pools when `feed_egress_enabled=true`. See
  the [egress runbook](snapper-egress.md) for public tunnel readiness and
  deploy order. Each pool-bearing
  process publishes a read-only `system.egress.snapshot` frame on the
  heartbeat cadence; the API process subscribes to those frames and merges the
  latest per-container snapshots into `GET /api/health/egress` for
  observability only. The `snapper-egress` sidecar also publishes
  `system.egress.transfer` samples from `wg show <iface> dump`; the API joins
  those onto SOCKS5 route rows by listener port without changing route
  selection.

**Multi-instance deployment (AI-review fanout dedup):**
multi-worker uvicorn is a supported production topology. The
shared ZMQ XPUB-XSUB broker delivers every internal bus event to
every FastAPI worker's ``AiReviewService.start_bus_listener``;
each subscribed topic has its own dedup story so connected
clients see exactly one external WS frame per source event
regardless of worker count:

- ``bus.delegate_offline`` is idempotent at the DB layer — the
  handler runs a per-row ``atomic_dispatch_fanout_with_audit`` CAS
  UPDATE, so only one worker wins per affected review row even when
  every worker receives the bus event.
- ``bus.ai_review_decision`` is process-local — the handler resolves
  an ``asyncio.Future`` from the per-worker registry populated by
  the worker that ran ``create_review`` for the strategy await loop.
  Other workers stash the event in a bounded pending-resolution
  cache (1024-entry hard cap, 30s TTL); cache memory across the
  cluster is bounded by ``N × 1024`` entries even at peak.
- ``bus.caps_violation_after_ai_approve`` is gated by deterministic
  partitioning. ``handle_caps_violation_bus_message`` short-circuits
  on ``ShardOwnership.owns(msg.review_public_id)``; exactly one
  worker (the SHA-256 owner of the review row) re-publishes the
  external ``ai_reviews.*.caps_violation`` frame. Other workers
  observe the bus event, log a debug skip, and return False.
  ``instance_count == 1`` (default deployment) makes
  ``ShardOwnership.owns`` return True unconditionally so behaviour
  is byte-identical to single-worker.

The same partitioning primitive backs the Trade Runtime shard
ownership; AI-review reuses it via the
``set_shard_ownership(ShardOwnership(coordinator_instance_id,
coordinator_instance_count))`` injection seam wired by the FastAPI
lifespan after the publisher seam and before the bus listener
starts.

**Operational scaling:** raise
``SNAPPER_COORDINATOR_INSTANCE_COUNT`` to N and start N FastAPI
workers each with a distinct ``SNAPPER_COORDINATOR_INSTANCE_ID`` in
``[0, N)`` (env vars only — ``snapper server`` does not expose
per-worker CLI flags; the ``--instance-id`` / ``--instance-count``
CLI flags exist on ``snapper trade-zmq`` for the Trade Runtime
coordinator partitioning, not on the FastAPI server). Each worker
subscribes to every bus topic; only the SHA-256 owner runs the
caps-violation external fanout.

## Execution Plans

The Execution Plans framework provides a unified control plane above the
existing TradeCommand spine. Manual orders, brackets, and trailing stops use
`ExecutionPlan` instances evaluated by pluggable `PlanEvaluator` classes
running inside `PlanExecutorService`. Strategy signals also have a direct
trade-runtime path that writes `TradeCommand` rows without creating a plan.

**Tables:** `execution_plans` (plan state + lifecycle), `execution_plan_checkpoints`
(high-churn evaluator state), `execution_plan_decisions` (tiered decision log),
`execution_plan_decision_outbox` (durable retry state for the `plans.decisions`
ZMQ fanout — written in the same transaction as each decision row the plan
executor logs, drained with capped exponential backoff after publish failures;
REST-surface decision rows are logged without an outbox entry),
`instrument_order_capabilities` (capability matrix), `venue_fee_schedules` (fee tiers),
`position_cycles` (one open→close lifetime per shard, brackets attach by `position_cycle_public_id`).

**Plan types:** `manual_once` (shipped),
`bracket` (shipped — attaches to a `position_cycles` row),
`trailing_stop` (shipped — stateful ratcheting stop with
checkpoint persistence, separate `/api/trailing-stops` route module),
`passive_mm`, `peg`, and `scheduler` are reserved vocabulary without registered
evaluators in `application/plans/service.py`; they are not executable plan types.

**Manual order create flow:** `POST /api/orders` creates a `manual_once`
plan (pending), stamps `child_client_order_id` and `native_instrument`
into `plan.params`, and transitions the plan to `active` before inserting a
`create` `TradeCommand` for the outbox dispatcher. This ordering prevents a
fast fill or local expiry from being overwritten by a later activation.
Command insertion failures mark the plan `failed`. A crash between activation
and command insertion can leave an active plan without a command; activation
alone never places an order. The command row stores
the CORE order-type vocabulary (`market`/`limit`/`stop`/`stop_limit`)
plus the `stop_price` trigger for stop types; translation to the venue
wire vocabulary (`stop-loss`/`stop-loss-limit`) happens only at the
executor's venue boundary. Cancel/flatten readers resolve the order type
through `core_order_type_from_plan_params`, which still normalizes the
legacy `venue_order_type` param carried by older plans. The
`OutboxDispatcher` inside `TraderCoordinator` publishes the command as
`OrderRequestData` on the `orders.commands.{ex}.{instr}.submit` topic after
ensuring an engine owns its exact shard and full wallet. Existing engine
positions and pending intent are preserved. Commands expired by the local
dispatch TTL publish an `OrderData` expiry on `orders.events.` so the
plan executor can mark the manual plan `expired` without a venue response.

**Fill propagation:** `PlanExecutorService` subscribes to
`orders.events.` and `market.` on the broker XPUB and consumes every
fill. On an unknown child ID, it resolves the durable command-to-plan link and
indexes an active manual plan created after its startup snapshot before applying
the event. Cumulative `ExecutionData.size` is compared against
`plan.filled_quantity` with a small epsilon so duplicate or stale frames
are dropped. Partial fills update `filled_quantity` and keep the plan
`active`; full fills transition the plan to `completed` with
`completed_at` stamped via SCD2.

**Cancel flow:** `POST /api/orders/{plan_public_id}/cancel` (plan id path)
or `POST /api/orders/by-client-order-id/{client_order_id}/cancel` (UI
convenience route) resolves the plan, verifies wallet scope, transitions
the plan to `cancel_requested`, hydrates `exchange_order_id` from the
active `orders` row, and inserts a `cancel` `TradeCommand`. On insert
failure the plan is rolled back to `failed` and the route returns
HTTP 500 — this is terminal (no retry). `PlanExecutorService._recover_plans`
on the next service restart re-emits cancel commands only for plans
still in `cancel_requested` state (deduplicated via
`has_pending_cancel_command`); `failed` plans are not retried. A child
whose create or submit command already ended `cancelled`, `filled` or
`expired` with venue evidence gets no new cancel; a child whose lookup
fails gets none either, and the failure is logged. The plan itself stays
`cancel_requested`.
The outbox dispatcher branches on `command_type` and re-hydrates
`exchange_order_id` one more time at publish time so a late venue ACK
is picked up, then publishes `OrderCancelData` on the
`orders.commands.{ex}.{instr}.cancel` topic.

**Listen loop resilience:** per-message exceptions (parse failures,
handler errors) are caught inside the loop so a single bad frame
cannot silently stop the service. Transient `recv_multipart` errors
retry with a 100 ms backoff. `asyncio.CancelledError` still unwinds
the loop for graceful shutdown. After `_setup_subscriber()` the service
sleeps 500 ms for ZMQ XPUB/XSUB slow-joiner stabilization before
recovery to avoid losing terminal events triggered by stranded-cancel
re-emits.

**Cash fills out of order:** a Kraken Spot cash sale never opens a short, so
Snapper drops the part that exceeds the recorded inventory. The position then
depends on the order of the fills, and a lost private stream can deliver them in
another order than Kraken executed them. Each shard therefore keeps its newest 64
cash fills. A fill older than a booked one is put at its place by venue time, and
the quantity, entry price and result are computed again. A native execution has an
exact time. A corrective fill, or one that absorbed a missed execution, has only a
range: from the creation of its order, which the UUID7 order id holds, to the time
Snapper recorded it, with five seconds of margin for the clocks. The shard is held
when a purchase and a sale have the same time or overlapping ranges, when
overlapping sales together exceed the inventory, or when a fill may be older than
the kept ones. The checkpoint doesn't store the fills. A restart reads them from
the venue events. The P&L timeline has its own fold and doesn't apply this rule.

**Position cycles:** the `position_cycles` table represents one
flat→non-flat→flat lifetime per shard via the standard
`TemporalMixin` SCD2 envelope. A partial unique
index `uq_pc_shard_open_active` enforces at most one open cycle per
`shard_key` at any instant. Five repository methods cover the lifecycle:
`insert_position_cycle`, `close_position_cycle` (SCD2 close-and-insert),
`get_open_position_cycle` (lookup by `shard_key` because paper shards
embed `strategy_tag`), `flip_position_cycle` (TOCTOU-hardened atomic
close+open with `shard_key` match assertion), and
`update_position_cycle_max_qty` (monotonic — silent no-op when the new
peak does not strictly exceed the existing one). The repository methods
are called from the trader (not from `TradeService`, which stays sync
and pure); `ShardState` carries trader-owned cache fields
`active_cycle_public_id` and `active_cycle_max_qty`.

The trader's `_sync_fill_to_trade_service` samples `old_qty` before
`apply_venue_event` and `new_qty` after, then delegates to
`_sync_position_cycle_on_fill`. That helper classifies the transition
via `TradeService._detect_cycle_transition` (returns
`Literal["open", "close", "flip", "scale_up"] | None` with a 1e-12
epsilon to match the existing zero-snap) and issues the matching
repository call. Four guards apply: degraded-identity fail-closed when
`engine.wallet_public_id` is falsy, idempotency on open via a
`get_open_position_cycle` pre-check, async `instrument_public_id`
resolution via `get_instrument_public_id_by_symbol`, and a symmetric DB
fallback on close/flip/scale_up paths so a degraded restart cannot
reuse a stale cycle row from a prior life of the shard. When a flip's
instrument resolution fails, the trader degrades to close-only — the
old cycle is closed cleanly, the new leg is left uncovered with an
audit-gap warning, and the cache is cleared so subsequent fail-soft
paths handle themselves correctly.

`_recover_engine_state` runs `_reconcile_position_cycles` as a fourth
recovery pass, after engine state is rebuilt and before the trading
loop starts. It iterates `self.engines` (engines, not `TradeService`,
because full replay rebuilds `engine.position_qty` but not the
projection) and handles four cases: recovered flat with a stale open
row → close the row; recovered non-flat with a matching-direction open
row → hydrate the cache and bump `max_qty` if downtime scaled-up beyond
the stored peak; recovered non-flat with an opposite-direction row →
atomic flip via `flip_position_cycle` (or degrade to close-only on
unresolved instrument); recovered non-flat with no row → bootstrap a
synthetic cycle. Brackets attach to `position_cycle_public_id`, not
to an order, so a flat reopen does not inherit stale stop levels.
Orphan cycles (open rows without a matching engine) can be detected
via `GET /api/position-cycles/open` and closed individually with
`POST /api/position-cycles/close-orphan` or in bulk with
`POST /api/position-cycles/sweep-orphans`.

**`max_qty` is per-cycle, not lifetime.** Each `position_cycles` row
tracks the peak absolute quantity reached within its own
`opened_at → closed_at` window. A new cycle on the same shard starts
a fresh accumulator at `abs(opening_qty)`; it does not inherit or
max against prior cycles' peaks. This matches the bracket-evaluator
contract: a bracket attaching to cycle C1 is sized against C1's
peak, not against all-time peak. A future UI surfacing `max_qty`
must scope to the individual cycle row; summing or max-ing across
cycles would conflate independent trading episodes.

## Security

### Settings Encryption

Sensitive data (API keys) are encrypted in the database:

```mermaid
flowchart TB
    Input["Master Password + Salt"] --> KDF["Key Derivation PBKDF2"]
    KDF --> Encryption["Fernet (AES-128-CBC + HMAC-SHA256)"]
    Encryption --> DB["Encrypted Setting in DB"]
```

### Backtesting

The backtesting subsystem runs strategy simulations against historical candle
data. It supports both direct repository-backed candle streaming and ZMQ replay
through the same strategy processing contract.

**Architecture:**

- **BacktestConfig** (Pydantic): Strategy, instruments, date range, fill model
- **DirectDbEngine**: Candle-driven simulation loop with time-batched processing
- **ZmqReplayEngine**: Replay mode that publishes historical candles through
  `ReplayPublisher` on the same topic shape used by live feeds
- **ResultCollector**: In-memory artifact buffer (signals, trades, equity)
- **BacktestMetrics**: Pure-math metrics computation (Sharpe, Sortino, CAGR, etc.)
- **BacktestRunnerProcess**: ONE_SHOT RegisterableProcess orchestrating lifecycle
- **BacktestRepository**: Separate repo sharing session_factory, SCD2 status transitions

**Lifecycle:** pending -> running -> completed | failed | cancelled

**Boot reconciliation:** Orphaned runs (pending/running/cancel_requested) are
swept to failed at server startup via `reconcile_stale_runs()`. This runs
only on the normal startup path (skipped in `SERVER_API_ONLY` mode).

**Storage:** 7 bitemporal tables (BacktestRun, BacktestEvent,
BacktestSignal, BacktestTrade, BacktestEquityPoint, BacktestResult,
BacktestComparison) all with TemporalMixin.

### Authentication

- JWT tokens via HTTP-only cookies (access: 15min, refresh: 7 days)
- CSRF tokens for mutating requests
- WebSocket tokens (single-use per API worker; spent tickets are kept in each
  worker's in-memory store, so a multi-worker deployment enforces one-shot
  consumption independently per worker)
- Bcrypt password hashing

## Kraken FCM market data (TradFi)

Kraken's FCM platform hosts index-futures, energy, metals, and yield
contracts (collective name: "TradFi" in this project). Unlike crypto
spot + perpetuals, the FCM feed has no implemented Snapper order route. Reviewed
public API references do not establish an order API for this feed; Kraken's US
Perps API is a separate product. These instruments remain observation-only.
See [execution support](order-execution.md) for the distinction between this
feed, tokenized assets and Kraken Futures, and the remaining accounting work.

### Data sources

- REST instrument metadata:
  `iapi.kraken.com/api/internal/markets/all/futures-contracts`.
  Reverse-engineered from `pro.kraken.com` (requires
  `Origin: https://pro.kraken.com` + `Referer: https://pro.kraken.com/`
  headers). Powers the `kraken_equities_symbol_updater` process.
- REST historical candles:
  `iapi.kraken.com/api/internal/markets/{ws_symbol}/ticker/history`.
  Same Origin/Referer requirement. Drives
  `KrakenEquitiesExchangeClient.get_ohlcv()` and the
  `kraken_equities_aggregates_backfill` process. Intervals
  `{1, 5, 15, 30, 60, 1440}` minutes accepted.
- WebSocket ticks + trades: `wss://ws-equities.kraken.com` by default
  (Kraken Spot WS v2 protocol with `asset_class: futures_contract`).
  The public feed is delayed ~10 minutes per FCM policy. When
  `kraken_equities_realtime_ws_enabled=true`, the publisher first mints
  a Kraken Spot WebSockets token from the configured
  `kraken_equities_realtime_wallet_public_id` override (a wallet public id
  or a `label:<wallet-label>` pin resolved to the single matching live
  wallet), or auto-selects
  the first active Kraken Spot `api_key_secret` wallet credential when the
  setting is empty, and connects to `wss://ws-equities-auth.kraken.com/?f`;
  subscribe params receive the token in memory only. Mint, credential, or
  autolookup failure falls back to the public delayed URL. The token mint
  uses the public `kraken_equities` route selection shared with the
  authenticated Equities WebSocket, preserving
  source-IP consistency for tokens that may be IP-bound. The outer envelope's
  `delayed` flag propagates onto every `TickData.is_delayed` value so ZMQ
  subscribers can distinguish delayed and realtime frames.

The token mint uses the Spot key permission listed in
[Kraken Spot API key permissions](configuration.md#kraken-spot-api-key-permissions).

### Capability model

Each TradFi symbol is seeded with a
`SymbolExchangeCapability(exchange="kraken_equities", can_trade=False,
can_market_data=True)` row. Every order-entry REST route
(`/api/orders`, `/api/execution-plans`, `/api/trailing-stops`) calls
`snapper.server._capability_guard.require_tradable` before emitting a
TradeCommand — market-data-only submits fail with HTTP 422
`error_code=instrument_market_data_only`. The AST meta-test at
`tests/meta/test_order_entry_capability_guard.py` enforces that every
enumerated submit handler imports and calls the guard.

### Frontend UX

`GET /api/exchanges/{exchange}/instruments/detail` exposes
capability-aware rows (`InstrumentDetailData` — symbol +
`can_trade` + `can_market_data` + `instrument_kind` + `expiry_at`).
`MarketData.tsx` renders a "Market-data only" badge next to the page
title when the currently-selected instrument is observation-only and
marks every `can_trade=false` row in the instrument dropdown with
the same pill. `NewOrderModal.tsx` consumes the same endpoint, shows
an amber inline notice, suffixes option labels with `— market-data
only`, and disables the submit button. Submit failures branch on
`APIError.details.error_code` via `errorMessages.ts`.

### Cross-asset strategy pattern (informational)

Strategies may subscribe TradFi candles via the normal
`market.kraken_equities.{symbol}.candles.{timeframe}` topic and emit
signals whose `instrument` targets a `can_trade=True` execution
instrument such as ordinary crypto spot. xStocks creation remains unavailable
until its unit and accounting integration is complete; see
[order execution support](order-execution.md). See
`src/snapper/strategies/examples/tradfi_observe_crypto_execute.py`
for an illustrative EMA-crossover implementation + activation
instructions in the module docstring. The backtest engines process
multi-feed batches and route simulated fills to the signalled
execution instrument. `BacktestConfig.target_execution_exchange`
selects the fill venue when it differs from the source feed, and both
direct-DB and ZMQ replay modes build topics for every configured
exchange/instrument feed.

### Operational runbook

See `docs/operations.md` "Kraken Equities (TradFi) market data" for
enable-the-feed steps (SQL DB `Setting` toggles), backfill invocation,
quarterly rotation cadence, and troubleshooting (iapi reachability
checks, WS disconnect loops).
