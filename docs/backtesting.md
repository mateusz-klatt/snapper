# Backtesting

Snapper ships two backtest execution engines, both producing the same
artifacts (signals, trades, equity points) so a strategy author can pick
either path with confidence.

## First backtest in a disposable container

Use a local Snapper image. Set `SNAPPER_IMAGE` to its tag if it differs
from `klattm/snapper:latest`. This example runs offline with an empty
SQLite database. Docker discards the database and CSV files on exit.
No keys, private files or external services are required.

Database initialization supplies the symbol catalogue. The development
seed adds local accounts and settings. The import creates
the Polygon instrument and loads 336 synthetic hourly candles in the
Polygon cache format. The first three days are available for indicator
warmup. The prices only exercise the software.

```bash
docker run --pull=never --rm -i --network none --no-healthcheck \
    -e DB_URL=sqlite+aiosqlite:////tmp/backtest.db \
    --entrypoint sh "${SNAPPER_IMAGE:-klattm/snapper:latest}" -es <<'SNAPPER'
snapper db-init
snapper db-seed --profile dev
cd /tmp
python - <<'PY'
import csv
import math
from datetime import UTC, datetime, timedelta
from pathlib import Path

cache = Path("data/polygon/cache/hour/BTC-USD/2026")
cache.mkdir(parents=True)
prices = [round(50000 + 3200 * math.sin(i / 8), 2) for i in range(337)]
for day in range(14):
    start = datetime(2026, 1, 1, tzinfo=UTC) + timedelta(days=day)
    with (cache / f"{start.date()}.csv").open("w", newline="") as stream:
        writer = csv.writer(stream)
        writer.writerow("timestamp open high low close volume vwap transactions".split())
        for hour in range(24):
            i = day * 24 + hour
            a, b = prices[i], prices[i + 1]
            stamp = (start + timedelta(hours=hour)).isoformat()
            writer.writerow([stamp, a, max(a, b) + 1, min(a, b) - 1, b, 50, (a + b) / 2, 150])
PY
snapper polygon-load-csv --symbol BTC-USD --timespan hour \
    --since 2026-01-01 --until 2026-01-14
snapper backtest-run --strategy MACDCrossover --instrument BTC-USD \
    --exchange polygon --timeframe 1h --execution-mode direct_db \
    --start 2026-01-04 --end 2026-01-14 --initial-cash 10000 \
    --params '{"fast":12,"slow":26,"signal_period":9}'
SNAPPER
```

Look for `Backtest completed`. With these inputs the engine records 241
equity points and nine fills. The CLI summary counts four closed trades.
The end date includes the candle opening at midnight UTC on January 14.

For your own data, check that the import loaded candles for the requested
exchange, symbol, interval and dates. Both engines fail a run with no
candles in the requested period, even if they read earlier warmup bars.
A run with candles can complete with zero trades.

Both engines load up to the latest `required_candle_history` completed bars
per instrument before the requested start. Gaps do not count as bars.
Strategies without a declared warmup keep all available history. Strategies
that require aligned legs also keep full history, since the latest bars of
each leg can fall on different dates. Results can change slightly for strategies
that keep state over the whole history, because a bounded warmup starts that
state later.

## Backtests started from the API

The web UI and API run each backtest in a separate, low-priority worker
process. Each API server admits one worker at a time and returns HTTP
409 while that worker owns the slot, including during cancellation.
The worker receives an allowlist of settings, including the database URL
and strategy discovery path. It skips dotenv loading and uses the server's
database account. SQLite and PostgreSQL use up to two asynchronous
connections and one synchronous connection for symbol lookups.
Replay uses a private broker. The worker writes progress to a pipe that the API reads
and publishes. A SQLite API server uses a file-backed database shared with
its worker. The CLI runs in its own calling process.

The worker has a 30-minute runtime limit and a 2 GiB memory limit.
Linux enforces the memory limit on address space. The API also monitors
elapsed time and resident memory, including on Windows. The API reserves
one process occurrence per run before it launches the worker. On worker
exit, the API finalizes an accepted cancellation or marks the owning
worker's unfinished run as failed. Graceful shutdown stops the child before
settling its run. After a server crash, startup finalizes accepted cancellations
and marks other unfinished runs as failed. In API-only deployments that can
share a database, recovery waits for the runtime limit plus two minutes so a
server restart preserves workers owned by another instance. Cancelling a
backtest directly from the CLI also records cancellation for that run.

The create API returns the run and its status even if the runner recorded
a failure before the launch call returned. Check `payload.status` and
`payload.error` for the outcome. A failure to launch the runner itself
returns HTTP 500.

## Authorization

Authorization uses the token's effective permissions from Snapper's
43-permission catalogue. The frontend opens the Backtests resource with
`read:backtests` and independently hides and rechecks each mutation.

| Surface | Required permission | Current named permission sets |
| --- | --- | --- |
| List strategy classes, runs, artifacts, and comparisons | `read:backtests` | `ai_reviewer`, `ai_delegate`, `viewer`, `auditor`, `operator`, `admin` |
| Create, cancel, or rerun a backtest | `manage:backtests` | `operator`, `admin` |
| Create a comparison | `create:backtest_comparisons` | `ai_reviewer`, `ai_delegate`, `operator`, `admin` |
| Subscribe to backtest progress | `read:backtests` | `ai_reviewer`, `ai_delegate`, `viewer`, `auditor`, `operator`, `admin` |

The current `viewer` and `auditor` sets have the full operator read surface
without backtest mutations. Wallet-bound REST endpoints require a selected
active wallet and revalidate its readability on every request. Reads accept
operator scope grants plus personal `wallet_user_read_grants`, or effective
`read:all_scopes` / `impersonate:operator` for global read access. The `auditor`
set has global read access; the `viewer` set remains scoped. Mutations use the
operator scope-grant plane. A personal read grant therefore permits inspection
without authorizing a run or comparison write.

## Execution modes

The `execution_mode` field on `BacktestConfig` selects which engine the
runner instantiates:

- `direct_db` — `DirectDbEngine` reads candles directly from the
  repository and feeds them into the strategy in-process. Lowest
  overhead; recommended for fast iteration.
- `zmq_replay` — `ZmqReplayEngine` spins up a private XPUB/XSUB broker
  on OS-assigned local ports, attaches the strategy as a SUB, and
  publishes candles via a `ReplayPublisher`. The handshake and candle stream
  use `market.paper.<source>` topics for every feed, so Polygon and Kraken
  can share a replay. Each payload retains its original source. This mode
  does not exercise production order dispatch, venue execution, or
  deployment wiring.

Both engines call the same `process_time_batch` helper for fill
simulation, signal recording, and equity sampling, so artifact parity
is structural rather than aspirational.

### Choosing between modes

| Concern | direct_db | zmq_replay |
|---|---|---|
| Speed | fastest (no IPC) | slower (per-candle ZMQ hop) |
| Fidelity | bypasses message bus | mirrors live wire path |
| Concurrency | at most one active run (global `uq_bt_single_running` invariant — see below) | at most one active run (same DB-enforced invariant) |
| Cancellation checks | between batches, throttled by `cancel_poll_ms` | per received candle, throttled by `cancel_poll_ms` |

## At-most-one-running invariant

Migration `0001_init` includes a partial unique index
`uq_bt_single_running` on `backtest_runs(status)` filtered to
`status='running' AND known_to=KNOWN_TO_MAX`. This is a declarative DB
guarantee — a second runner trying to transition `pending → running`
receives `IntegrityError` at COMMIT, the runner catches it via
`is_single_running_conflict` and transitions to `failed` with a clear
error message. No engine, no broker, no ports consumed for the loser.

The constraint is dialect-aware (PostgreSQL via asyncpg + SQLite via
aiosqlite); see `snapper.data.backtest_conflict` for detection details.

## Cancellation

`CancelProbe` polls `backtest_runs.status` between time batches
(Direct-DB) or per processed candle (ZMQ replay). Throttled by
`config.cancel_poll_ms` (default 500 ms), each DB read uses `asyncio.wait_for` with
`probe_timeout_s` (default 1.0 s). A timed-out probe logs a warning and
the next safe point retries. Cancellation is cooperative: strategy work,
database-driver cancellation cleanup, and terminal-status persistence can
extend latency beyond those settings. Completion and cancellation claim the
same current run row. If cancellation takes effect first, the worker discards
its proposed result. A cancellation request returns HTTP 409 if completion
has already won.

CLI runs reserve a pending row and use the same guarded start and atomic
result publication as API workers. The CLI holds a filesystem lock for the
run in the installation's shared `data/process-managers/backtests` directory.
Recovery settles a CLI row only after acquiring that run's published lock.
Elapsed time alone cannot establish that a CLI process died. Legacy rows and
runs whose ownership files are outside the shared filesystem require recovery
from their own installation or operator confirmation that the owner exited.

End-to-end cancel SLA target: ≤ 5 s from the API call
`POST /api/backtests/{run_id}/cancel` (which sets status to
`cancel_requested`) to terminal status `cancelled`.

## start_date warmup gating

Warmup consumes only candles that close at or before
`config.start_date`. A candle that opens before the start and closes
after it is skipped entirely, including its OHLC values. The first
candle opening at or after the start is eligible for strategy signals
and equity sampling.

Both engines honour the gate identically; the parity test
`tests/integration/test_backtest_hardening.py::TestHardeningIntegration::test_warmup_gating_parity_between_engines`
asserts equality of the per-signal (signal_time, signal_type, instrument)
tuples and per-point (point_time, equity) tuples between the two engines.

## Signal and fill artifacts

`process_time_batch` is the single execution/fill path for both engines.
For each timestamp batch, the engines settle opening funding and execute
eligible queued orders, then provide the completed candles to the strategy
and record equity at closing marks. Direct-DB and ZMQ replay read completed
bars through the inclusive end-date opening timestamp. Candles that close
by the start date can warm the strategy without producing artifacts.

Each strategy signal receives a UUID7 `public_id`. Its trade, when
executed, links to that ID through `backtest_trades.signal_public_id`.
Signal rows retain the source candle's `open_at` as `signal_time`, the
strategy side and target instrument, the latest observed target close
(or the strategy's price when the target has no close), and the run's
`snapshot_as_of` as the bus timestamp. Trade `executed_at` is the actual
execution bar's opening timestamp under next-open fills. The explicit
same-close option retains the legacy candle timestamp convention.

### Execution settings

Use the reserved `strategy_params._backtest` object in a REST create
request or pass it in the CLI's `--params` JSON. The same object is
accepted by `BacktestConfig`. These settings are saved with the run and
copied on rerun. The engine removes the reserved object from the strategy's
own parameters.

```json
{
  "_backtest": {
    "fill_delay_bars": 1,
    "accrue_funding": false,
    "allow_short": false
  }
}
```

- `fill_delay_bars` defaults to `1`. The first eligible open is on the
  target feed at or after the signal candle has closed. Larger values
  count subsequent eligible target bars. A signal without enough later
  bars remains in the signal history without a fill. When a run ends
  with queued orders, it logs a warning and stores their count in
  `extra_metrics.unfilled_orders_at_end`. Set `0` to opt into the
  legacy same-bar-close price.
- `accrue_funding` defaults to `false`. Enable it for backtests of native
  Kraken Futures perpetuals. The engine loads signed historical
  `perpetual_funding` rows at the candle snapshot. Missing hourly rates,
  off-boundary rates and duplicate events produce a `metric_warning` and
  increment `extra_metrics.futures_funding_warnings`. The result lists
  trading fees in `extra_metrics.trading_fees`. The `historical_events`
  model settles observed funding events without prorating partial hours.
  At a funding boundary a long position pays a positive rate and receives
  a negative rate. The simulator uses the candle open for a print at the
  opening boundary.
  With same-close execution it uses the candle close for a print at the
  closing boundary, before executing closing orders. Between those
  boundaries it uses the most recent known mark, counted in
  `extra_metrics.futures_funding_carried_marks`. It counts held events
  without a usable mark in `extra_metrics.futures_funding_unpriced_events`.
  `extra_metrics.futures_funding_cost` reports the signed estimate when all
  expected rates and usable marks are present. With gaps, the result puts
  the priced portion in `extra_metrics.futures_funding_partial_cost` if
  any held events could be priced. The final equity sample
  settles funding through the last observed bar, bounded by the run end.
  The closed trade's PnL includes the funding accrued while it was held.
- `allow_short` defaults to `false`. When `true`, a SELL signal from flat
  opens a 1x-collateralized short position sized against unencumbered
  capital (`cash - 2 * marked_short_exposure`) so short-sale proceeds
  never compound into leverage. Positive-strength signals from the
  opposite side close an open position without flipping in one fill.
- In cross-asset runs where `target_execution_exchange` is set and maps
  to a non-empty list in `instruments`, `DirectDbEngine` and
  `ZmqReplayEngine` populate `StrategyConfig.outputs` with only those
  target-venue symbols so observation-only feeds do not collide with
  output validation or single-output strategy constructors.

### Position sizing and trade returns

The `market` model adjusts the execution price by `slippage_bps` and
charges `commission_bps` on each executed fill's notional. A BUY invests
a fraction of available cash, including its commission. By default a SELL
closes the long position and is dropped when flat; with
`_backtest.allow_short` set to `true`, a SELL from flat opens a short
sized from unencumbered 1x capital (and a BUY closes an open short). A
zero-strength signal from either side closes the existing position and is
a no-op when flat. Positive BUY signals can add to a long position,
positive SELL signals can add to a short position up to 1x unencumbered
capital when shorting is enabled, and each leg of a multi-leg signal
executes independently.

A new run that names no commission pays the paper trading fee of the venue
that fills its orders: `PAPER_FUTURES_FEE_BPS` for `kraken_futures` and
`PAPER_FEE_BPS` for every other one. The venue is
`target_execution_exchange` if it is set. A `paper` target pays the fee of
the source feed. `0` means no fee. The default is resolved once, when the
run is created. The run stores the rate, includes it in its config hash and
keeps it on a rerun, so a later change of the settings does not touch it.
Runs from before this default keep the `0` that they were created with.
`BacktestConfig` itself has no default and requires `commission_bps`.

The close trade records realized PnL after entry and exit commissions.
Win rate, profit factor, average trade PnL, expectancy, and total realized
PnL all use those net results. Open positions contribute to marked equity
and have no realized trade PnL. The `fee` field still reports the
commission on each individual fill.

Sharpe and Sortino annualize from the configured candle interval.
Continuous feeds use a 365-day year. A confirmed US cash equity selects
the US session calendar for the whole run, including mixed equity and
continuous feeds. An equity-like Polygon symbol with missing catalog
metadata also selects the US session calendar. The result counts those
warnings in `extra_metrics.annualization_calendar_warnings`, and a
`metric_warning` event for `periods_per_year` identifies each affected
feed. Invalid or conflicting Polygon classification data fails the run
with an error identifying the symbol.

The engine uses the start-year US session count, with 252 sessions for
years outside the repository calendar. Intraday annualization counts the
candles that a standard 6.5-hour session touches, a partial one as a whole
bar. Candles start at fixed UTC times, but New York changes its clocks. A
session therefore has seven 1h bars all year, but two 4h bars in summer
and three in winter. A run across a change of the clocks uses the average
over its sessions. Holidays and data gaps do not change the length of a
standard session.
Weekly and monthly bars follow calendar cadence. CAGR uses elapsed
calendar time.

## ZMQ replay implementation notes

The replay path adds a few primitives the live system does not need:

- **Echo-ack handshake**: the publisher sends a sentinel
  `WARMUP_PUBLIC_ID` candle on every expected topic each round; the
  strategy mixin's `_listen_loop` ACKs each topic into
  `state.acked_topics` and only sets `state.subscriber_ready` when the
  set equals `state.expected_topics`. Up to `WARMUP_MAX_RETRIES=5`
  rounds of `WARMUP_READY_TIMEOUT_S=1.0 s` each; failure raises
  `BacktestReadinessTimeoutError`.
- **Drain coordinator**: counts published and acknowledged candles. The
  publisher pauses at 1,000 outstanding candles and drains the remaining
  backlog at end of stream. Both waits raise `BacktestDrainTimeoutError`
  with the two counters after 10 seconds without strategy progress.
  The publisher checks for cancellation while waiting for progress.
  The same timeout bounds each candle evaluation in the final batch.
- **Bounded cleanup**: the engine cancels publisher and listen tasks
  then `asyncio.wait(timeout=2.0)` — tasks that refuse to terminate are
  logged as leaks rather than silently kept alive.
- **Shielded DB writes**: the runner wraps every terminal-status DB
  write (`cancelled`, `failed`, fail-event insert) in `asyncio.shield`
  so a second cancel arriving mid-write does not interrupt the write
  coroutine.

## Advanced metrics, live progress, comparison

The backtest surface ships three interlocking capabilities:

### Advanced metrics

Eight additional metric columns on `backtest_results` — five
promoted from the `extra_metrics` JSON blob
(`sortino_ratio`, `cagr`, `calmar_ratio`, `expectancy`,
`avg_trade_pnl`) plus three net-new metrics computed in
`snapper.application.backtest.metrics`:

- **`max_drawdown_duration_seconds`** — longest peak-to-recovery
  window; unrecovered runs use the final suffix from last peak to
  end-of-curve. Degenerate input (fewer than two points, flat
  curve, monotonically non-decreasing (no drawdown ever
  observed)) returns `None` + a `metric_warning` event.
- **`exposure_ratio`** — fraction of total run duration during
  which the portfolio held a non-zero position; leading-edge
  interval attribution. Zero-trade runs with non-zero duration
  return `0.0` (not degenerate).
- **`turnover_ratio`** — total notional traded divided by mean
  equity. Zero-trade returns `0.0`; non-positive mean equity
  returns `None` + warning.

Read-side fallback at `GET /api/backtests/{id}` collapses older
`extra_metrics` JSON into the typed slots using explicit `is not
None` coalescing (never Python truthiness — preserves legitimate
`0.0` values). The response strips the five promoted names from the
emitted `extra_metrics` so mixed-vintage rows never surface the
same metric twice.

### Live progress (4-segment WS topic family)

Runner emits `BacktestProgressData` events on
`backtest.{wallet_public_id}.{run_public_id}.{event}` where
`event ∈ {started, progress, milestone, completed, failed,
cancelled}`. The existing ZMQ→WS bridge forwards the envelope to
every subscribed client.

- `BacktestProgressEvent` is the canonical Literal source of truth
  in `snapper.messaging.schemas.data`; topic validator, emitter,
  and frontend handlers all derive from it.
- `BacktestProgressEmitter` throttles `progress` at 250 ms,
  emits `milestone` events exactly once per 25/50/75 pct bucket
  (bypassing the throttle so milestones + progress at the same
  step do not collide), and fires `started` / terminal events
  once. Degrades gracefully when `total_candles=None` by disabling
  milestones and pinning `progress_pct=0.0`.
- Per-subscription wallet scope: `read:backtests` admits the topic category,
    then effective `read:all_scopes` or `impersonate:operator` permits subscription
    to any valid backtest prefix. Every other caller may subscribe only to
    prefixes matching its `active_wallet_public_id`. For those scoped callers,
    foreign-wallet or bare `backtest.` subscriptions are denied at the handler
    before the bridge is touched.
- `BacktestProgressData.milestone` carries a `@model_validator`
  enforcing the cross-field invariant `milestone is not None iff
  event == 'milestone'` so a malformed payload cannot reach the
  frontend chip logic.

### Config hash for auto-pair

Every new run persists a `config_hash` via
`compute_fingerprint(config, for_pairing=True)` — SHA-256 over the
pairing-stable configuration, including the strategy parameters, fill
model, commission, slippage, effective execution settings, and optional
`target_execution_exchange`. A simulation version keeps results from
before and after the validity changes from auto-pairing.
`execution_mode`, `snapshot_as_of`, `warmup_bars`, and `buffer_size`
are excluded so Direct-DB and ZMQ replay runs on the same config share
a hash.

`GET /api/backtests?config_hash={hash}` returns sibling runs for
the auto-pair UI; the repository query is wallet-scoped and
indexed on `(wallet_public_id, config_hash, timestamp)`.

### Comparison

`POST /api/backtests/compare` creates (or returns existing) a
comparison row and requires `create:backtest_comparisons`. The current
`ai_reviewer`, `ai_delegate`, `operator`, and `admin` sets contain that
permission; `viewer`, `auditor`, and `ai_researcher` do not. This preserves
historical comparison creation for review and delegate principals without
widening the read-only viewer and auditor sets. `GET /api/backtests/compare/{id}`
requires `read:backtests` and returns the comparison metadata plus the diff
**recomputed from current artifact rows** so metric-schema changes never stale
a persisted diff. The diff surfaces four shapes:

- `metrics_diff` — per-name `{run_a, run_b, delta, pct}` with
  explicit `is not None` precedence.
- `equity_overlay` — full-outer-joined equity samples on
  `point_time` with nullable per-leg fields.
- `trades_diff` — multiset matching on `(instrument, executed_at,
  side, quantized_qty, quantized_price)` at `1e-8` precision so
  IEEE drift collapses but real ticks stay distinct. Common
  entries carry `pnl_a`/`pnl_b`/`pnl_delta`.
- `signals_diff` — multiset on `(instrument, signal_time,
  signal_type)`.

Route ordering: compare endpoints are registered **before**
`/{run_id}` so `/compare` is not captured as `id="compare"`. Pair
is normalised to lexical `(min, max)` before insert. Duplicate
submit is idempotent via SELECT-then-INSERT with an
`IntegrityError` rollback+re-SELECT race recovery path.

### No-active-wallet fail-closed

Every wallet-bound backtest read endpoint (list, detail, trades, signals,
events, equity, and comparison reads) returns **400 `no active wallet selected`**
when `principal.active_wallet_public_id is None`. WS subscribes
respond with a `subscription_success` frame whose `status` is
`denied` (or `partial` when some requested topics succeeded), with
the offending topics surfaced in `denied_topics`. The picker
triggers a `selectWalletAndRefresh` on change that mints a new JWT
carrying the chosen wallet claim before swapping the client
scope, so REST and WS both authorise against the same wallet
after the picker moves.

`GET /api/backtests/strategy-classes` is the exception: it requires
`read:backtests` but is a global registry read and does not require an active
wallet.

## Cross-asset execution

Cross-asset strategies observe market data on one venue / instrument
and emit signals that execute on a *different* venue / instrument
(for example `TradFiObserveCryptoExecute` observes MNQM6-CME candles
on `kraken_equities` and emits BUY/SELL signals on `BTC-USD` / `kraken`).
The backtest engine supports this through a single config field.

`TradFiObserveCryptoExecute` is an illustrative, non-runnable example:
it is **not** auto-registered, so `BacktestConfig.validate_strategy_class`
rejects the config below as written. To run it, first copy the example
module to the strategies package root and decorate it with
`@register_strategy`, or substitute a registered strategy class
(`RSIReversion`, `MACDCrossover`, or `CointegrationPairs`). The
current registry is queryable at
`GET /api/backtests/strategy-classes`, which returns the sorted
`StrategyFactory` keys accepted as `strategy_class` values (see
[api.md](api.md)):

```python
BacktestConfig(
    strategy_class="TradFiObserveCryptoExecute",
    instruments={
        "kraken_equities": ["MNQM6-CME"],
        "kraken": ["BTC-USD"],
    },
    target_execution_exchange="kraken",
    start_date=..., end_date=...,
    wallet_public_id=...,
    initial_balance=10_000.0,
    commission_bps=80.0,
    strategy_params={"fast_period": 12, "slow_period": 26, "min_candles": 30},
)
```

### Attribution semantics

The simulator attributes a fill to `target_execution_exchange` when
set, or to the observing exchange by default. Delayed fills look first
for the target instrument on that venue. They can also use the observing
feed for the same instrument, or a uniquely configured feed for a
different target instrument. When providing a separate execution venue,
configure its target feed so the simulated price reflects that venue.
The persisted exchange fields remain on the run row.

### Multi-leg signal groups

The strategy validates all returned legs before the simulator processes
them. Each leg then gets its own signal ID, target feed and countdown.
Two legs can fill at different opens or have different execution outcomes
based on their respective feeds and available cash. In same-close mode
a hedge leg uses the partner instrument's latest observed close.

`CointegrationPairs` also requires a buffered partner price before it
emits its paired entry.

### Missing target prices

In next-open mode, a missing or ambiguous configured target feed blocks
the order. In same-close mode, an unavailable target close blocks the
fill. Both paths still record the signal. A positive count is exposed
as `extra_metrics.cross_asset_blocked_fills` on the run result.

### Scope limits

Two explicit non-goals in the current implementation:

- **Same-symbol multi-venue** — `PortfolioTracker.positions` is keyed by
  instrument only, so running BTC-USD on Kraken Spot + Kraken Futures
  simultaneously in one backtest is NOT supported. Cross-asset
  strategies in scope use distinct symbols across feeds.
- **Multi-target cross-asset** — a single
  `target_execution_exchange` per run means one strategy cannot emit
  signals for different target venues inside the same backtest.

### Supported: cross-asset via REST

`POST /api/backtests` accepts an optional `target_execution_exchange`
field on `BacktestCreateBody`. When set, simulated fills are
attributed to that order-capable venue while candles still feed from
`exchange`. A run with the field unset keeps the observing exchange
for attribution. The field round-trips
through DB persistence + the rerun endpoint, and surfaces on
`BacktestRunData` for frontend display. Allowed target values:
`paper` / `kraken` / `kraken_futures` / `walutomat`.

### Fingerprint + pairing

An explicit `target_execution_exchange` participates in both
fingerprints along with the effective engine settings. Cross-asset
runs that set a concrete execution venue can pair with a different
replay engine using the same configuration.
