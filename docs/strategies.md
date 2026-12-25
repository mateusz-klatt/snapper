# Trading Strategies

Snapper provides a framework for creating trading strategies based on
ZeroMQ messaging. Strategies subscribe to market data and publish signals.
Strategies produce intent only; the trade runtime owns order lifecycle,
positions, and cash projections. The engine places no protective stop
of its own: each strategy signals when to reduce or close its position. Separate
[trailing stop plans](#trailing-stop-plans) and bracket orders can also close one.

## Strategy Architecture

```mermaid
flowchart TB
    MarketData["Market Data<br/>ZMQ"] --> Strategy
    Broker["ZMQ Broker"]

    subgraph Strategy["BaseStrategy"]
        OnBar["on_candle()"]
        OnTick["on_tick()"]
        OnTrade["on_trade()"]
    end

    Strategy -->|signals.*| Broker
    Broker -->|signals.*| Coordinator["Trade Runtime"]
    Coordinator -->|orders.commands.*| Broker
    Broker -->|orders.commands.*| Executor["Order Executor"]
```

## Authorization

Authorization uses effective token permissions from Snapper's 43-permission
catalogue, not a role hierarchy. The frontend opens the Strategies resource
with `read:strategies`, derives each control from its exact mutation
permission, and rechecks that permission when the action runs.

| Surface | Required permission | Current named permission sets |
| --- | --- | --- |
| `GET /api/strategies` | `read:strategies` | `ai_reviewer`, `ai_delegate`, `viewer`, `auditor`, `operator`, `admin` |
| Read the process catalogue, configured rows, schemas, and runs | `read:processes` | `viewer`, `auditor`, `operator`, `admin` |
| Register a disabled strategy or edit its scope | `configure:strategies` | `operator`, `admin` |
| Register an enabled strategy | `configure:strategies` and `start:strategies` | `operator`, `admin` |
| Start or enable a strategy | `start:strategies` | `operator`, `admin` |
| Stop or disable a strategy | `stop:strategies` | `operator`, `admin` |
| Restart desired state | `start:strategies` and `stop:strategies` | `operator`, `admin` |
| Create a backtest from a strategy card | `manage:backtests` | `operator`, `admin` |

The current `viewer` and `auditor` sets contain both read permissions, so they
see the full operator read surface while every strategy mutation remains unavailable.
Strategy targets use these target-specific permissions; `manage:processes`
continues to authorize only non-strategy process targets. Scope configuration
and launch also validate operator membership, wallet grants, and live-output
coverage.

## Live order quantity cap

Set `parameters.max_order_base_qty` to a positive finite JSON number in base-asset
units, and configure `parameters.order_base_qty` (or `params.order_base_qty`) to a
positive finite JSON number at or below `max_order_base_qty`. On live exchanges with
`origin="live"`, signal `strength` is interpreted as the target position size in
base-asset units (parsed and preserved as an exact `Decimal` from the raw wire JSON
through admission); paper and non-live (`origin != "live"`) signals keep the
`0.0 <= strength <= 1.0` confidence ceiling. Each enabled live strategy must own its
wallet, exchange and output instrument combination exclusively. Paper strategies may
omit both sizing fields. RSI, MACD, and the TradFi-to-crypto example use the
configured base quantity for live entry targets. Cointegration applies its hedge
ratio to the live base target or paper strength and skips the entire entry if
the hedge would exceed the applicable limit.

The trading engine reads the persisted policy (`order_base_qty` and
`max_order_base_qty`) for each live signal:

- Opening new exposure, scaling in (increasing exposure), and flipping through zero
  require a valid `order_base_qty` (`0 < order_base_qty <= max_order_base_qty`).
  An oversized opening or scale-in target is refused.
- A reversal whose closing and opening quantities together fit within `order_base_qty`
  can execute in one order. If the combined quantity exceeds that limit, the engine
  logs `reversal_open_leg_deferred` and submits only the close, subject to
  `max_order_base_qty`. A subsequent signal can open the new position once flat.
- A signal that only reduces or closes an existing position toward flat (never
  crossing zero) is admitted even when `order_base_qty` is omitted. Its order size is
  derived strictly from the current position (never exceeding it). The independent
  `max_order_base_qty` applies to the submitted reduction by default. An
  administrator can opt in to an exemption for proven position reductions. See
  [Live caps and closing orders](operations.md#live-caps-and-closing-orders). Any configured
  `order_base_qty` must still be valid
  and `<= max_order_base_qty`.
- On spot `base_asset` venues, the engine floors the order quantity to the venue lot.
- On `kraken_futures` `contract_count` instruments, contract conversion requires
  explicit `contract_payoff_model="linear"` metadata (refusing `None` and `"inverse"`)
  and converts base quantity to whole contracts via exact `Decimal` division by
  `contract_size`, refusing missing/non-positive multipliers, fractional contract
  counts, or contract counts that floor to zero. Engine and portfolio positions remain
  in contracts while every monetary calculation (cash, realized PnL, mark-to-market
  equity, notional exposure, leverage, drawdown, and funding) applies `contract_size`.
  Fill projection and recovery require linear contract terms at the fill timestamp.
- While `kraken_futures` order submission is gated off by `product_execution_refusal`,
  the engine refuses `kraken_futures` orders at command creation with
  `futures_execution_not_enabled` before writing any durable `TradeCommand` or
  paired-execution group. This covers signals that close a position too.

A quantity equal to the limit is allowed. Repeated orders can accumulate wallet
exposure beyond the per-order limit.

Every live strategy order also passes the
[EUR notional gate](configuration.md#live-trading-interlock-kill-switch)
with its executable quantity. The EUR cap applies to opens, closes,
reversals, and paired compensation.

If a full close would exceed the cap, the strategy can submit individual
under-cap reductions. Manual orders and independently authorized protective
exits also pass the EUR notional gate.

Before rollout, inventory and pause existing live strategy configs. Backfill
each cap through the strategy scope editor and reconcile outstanding orders
and commands submitted before the cap was deployed. Enable each live strategy
after its cap and wallet scope are valid. A live configuration without a valid
cap cannot be enabled or started.

## One-shot round trip

`OneShotRoundtrip` buys one configured base quantity and sells that quantity
once. The managed process is registered disabled. An operator enables a named
run only after choosing a fresh strategy name, one Kraken spot output, a
wallet, an operator, `params.quantity`, and `parameters.max_order_base_qty`.
The quantity has to be greater than zero and at most one, aligned to the
venue lot, at least the venue minimum, and no larger than the cap. The
strategy requires live tick quotes for that output before it can buy. It
also accepts live trades as reference marks. It does not reassert targets
and is omitted from backtest selection.

The journal stores one row per strategy name. Its phases are `buy_sent`,
`buy_filled`, `sell_sent`, and `done`. A finished row keeps the outcome
`success` or `incident`. The strategy writes the phase, the signal id, the
deadline, and the signal row in one transaction, then publishes that
committed signal. A lost or ambiguous publish is not retried, and the claim
still counts. A buy expires three minutes after it was claimed. The exit has ten
minutes from the moment the buy is proven, because a sell that is refused before
it leaves Snapper can take two minutes to come back. A filled buy stores the
execution identity, the checkpoint watermark, and the proven long before the
exit deadline starts. Success requires both command ids and that buy proof. A
sell command is stored only with its sell signal and exit deadline. The quantity
and the cap are finite decimals, the quantity is greater than zero and at most
one, the cap is at least the quantity, and both texts fit the journal columns.

The strategy does not retry the buy and does not cancel a working venue order.
It sells again only when the journal can prove that the previous sell never left
Snapper: the command ended as `failed`, `rejected` or `expired`, and its wallet
reservation was never claimed for sending. An executor never sends a command that
has ended, even if it receives it late. The poll closes the reservation for good,
and the row returns to `buy_filled` with its original exit deadline. A sell is not
repeated if it was claimed for sending, if somebody cancelled it, or if later
evidence can't change its refusal, for example because it is larger than the
holding.
Any other rejection, a partial fill, halt, stale price, cash-proof failure,
leftover inventory, or deadline finishes the row as `done` with outcome `incident`.
The process then stays idle until an operator disables it. The operator
reconciles any remaining order or inventory, including a fill that arrives
after the deadline. Cancelling a venue order that is still working is a
separate operator action. Downgrading the journal migration refuses while
any row exists. Dropping those rows would make a strategy name that already
traded look unstarted after the table is created again. Reconcile the
exposure first, then remove the journal row explicitly if the empty table
should be dropped.

The entry is one marketable limit buy. Its ceiling is the observed live
best ask plus 1%, rounded down to the venue price increment. An aligned
price below the observed ask leaves the strategy idle. The quote balance
must cover the full limit notional plus fees. The journal pins that price
and the venue timestamp for admission. The executor refuses the buy before
it reaches Kraken if the venue adapter cannot confirm that its formatted
limit equals the journaled price. A price move or partial fill can leave a
remainder at the venue for the operator to reconcile.

The exit is one market sell with no leverage and `reduce_only` left false.
The EUR cap values the buy at its journaled limit and the sell at a
fresh mark with the market buffer. A refused buy records a journal
incident. A refused sell waits for the next poll if the refusal can clear by
itself, for example while the engine has not heard yet how its previous order
ended. Any other refused sell is an incident too.

The executor publishes the credential revision it loaded at startup. Before
enabling the strategy, record an attestation for that exact revision with
[`snapper oneshot-attest-cash`](cli.md#oneshot-attest-cash). Use
`--confirm-margin-and-borrow-disabled` after verifying in Kraken that the key
cannot use margin or borrow. Use `--owner-waiver-margin-capable-key` for the
margin-capable key covered by the owner's 2026-12-08 leverage allowance.
That record stores the key capability and the owner's verbatim allowance.
Pass exactly one of those flags. The buy
claim pins the attested revision, and both legs check the loaded revision
again before venue submit. Either attestation kind satisfies that check for
the loaded revision. A stale or different credential revision still refuses.
The gate logs which kind it used. The buy requires a current private
account observation taken after the attestation, with free quote funds and no
margin positions. The account may hold a remainder of the base asset that is
smaller than the pair's smallest order, because no order can sell it. The run
sells only what it bought. The sell requires the same attested
revision and absence of open leverage or unexplained borrow evidence.

Finished leverage history on the account does not block the round trip. The
owner chose this for #606 on 2026-12-16, so the run can use the main Kraken
account. Snapper's own records still refuse in three cases:

- A leveraged live command or order that is not terminal.
- Any current borrow or rollover accrual on the wallet, however old. This
  release has no venue-proven clock that could show a borrow was settled.
- Leverage on the round trip's own commands or on their order rows.

Before each buy claim, the executor reads the whole account once through
Snapper's own Kraken connector: every open order and every `OpenPositions`
entry. An open order on the trial pair, any working leveraged order on any
pair, or any unclosed long or short margin size refuses the buy. Equal long
and short sizes refuse too. A failed or malformed read leaves the probe
unanswered, and the strategy stays idle. Only a result of this account-wide
read permits a buy, so a pair-only result written by an earlier release is
ignored. The exit and completion evidence repeats the account-wide read
after the paid buy. It ignores the filled leg's own order, which Kraken may
still list as open. Another order on the pair, margin, or an answer that
Snapper can't classify revokes an earlier proof at once. If a second read finds
the same, the run records an `open-order` or `margin` incident instead of cash
proof or success.

The connector sends one private request at a time, and a read waits until three
seconds have passed since the last one. The reads that an order depends on queue
for the connection: the one-shot evidence, the wallet check before a send and
the wallet snapshot every minute. The loss guard reads the same account every 20
seconds, but it stands back while another read runs or waits. Without a valid
sample for two minutes, the wallet takes no new exposure. So the one-shot makes
one round of reads and then waits until the guard has stored a valid sample, or
for a minute if none comes.

A round covers either the fee debits of a filled order or the account. The fee
debits are verified once and the result is stored, because they never change. A
read of the account usually takes less than 15 seconds and is given up after 25.
After the paid buy, a read that contradicts cash is repeated at once. A clean
read proves the leg for 30 seconds, counted from its start, and a later timeout
does not revoke it early. If the leg still waits after that, the account is read
again.

Snapper has no margin portfolio evaluator yet, so it cannot value or
reconcile margin positions itself. It also does not read Kraken credit lines,
which are VIP-only, or Borrow and Flexline loans. Before the #606 trial, the
owner confirms that the account has no active loan, answering only yes or
no. Zero accrual rows in Snapper only mean that Snapper recorded none. After
the run, two agents from different families reconcile the books by hand
against Kraken's records: balances before and after, both trades, both fees,
and the ledger.
Both orders request quote-currency fees with Kraken's `fciq` flag. The
executor verifies the actual fee debits from Kraken's trade and ledger
records. A base-asset or other non-quote fee stops the run. The key needs
permission to query open orders and trades, closed orders and trades, and
ledger entries.

All these reads use the attested credential revision and direct executor
egress only. The local scope must also have no other live order or unresolved
venue event. The checkpoint must cover the fills and all unresolved lifecycle
evidence. A late acceptance for an already covered terminal fill does not
invalidate it.

While a leg waits for its claim, the strategy logs the reason once a minute, for
example `One-shot round trip ... waits to buy: venue-evidence`. A claimed sell
that meets `venue-evidence` or `checkpoint-behind` at admission also goes back to
the poll and waits.

| Reason | What the leg waits for |
|---|---|
| `price` | A live price for the pair |
| `publisher` | The strategy's connection for sending signals |
| `config` | A stored configuration that matches the running strategy and allows this order |
| `trading-mode` | Live trading to be switched on |
| `halt` | The end of a trading halt on this wallet or strategy |
| `spec` | A current specification of the pair that accepts the quantity |
| `ask-price` | An ask from which a limit price can be built |
| `credential` | The executor to publish the credential revision that it loaded |
| `cash-proof` | An attested credential, enough free quote funds, no base position and no margin |
| `wallet-snapshot` | A wallet snapshot that worked and is at most 90 seconds old. The trader refuses the order without it |
| `venue-evidence` | A current read of the whole account that finds nothing in the way |
| `open-order` | Another position, live order or unresolved venue event on the scope to end. An order that Kraken refused or never got counts until its reservation is closed and its guard is released |
| `position-unproven` | Exactly one position checkpoint. The first run on a pair writes it, if every earlier live order there provably ended without a fill |
| `price-stale` | A newer price, because this one aged while the evidence was read |
| `checkpoint-behind` | The checkpoint to cover every venue event of the buy |

A sell waits only for `price`, `publisher`, `venue-evidence` or
`checkpoint-behind`, or because its admission was refused for a reason that can
clear by itself. Everything else that stops it is an incident.

A price used for a claim has to come from a live tick or trade topic for
the pinned venue and instrument. Its age is the venue time: `executed_at`
on a trade, and the venue source time on a tick. A missing or future venue
time is rejected. The venue age is checked again immediately before publish
and in the BUY admission transaction. An expired claimed quote records a
`price-stale` incident.
A fresh wallet with no checkpoint can start when its current account
observation proves a funded flat cash scope, its loaded revision is attested,
and the scope has no venue history or live orders.
The claim then records a flat zero checkpoint. Any venue history blocks
that bootstrap. Downgrade takes a write-excluding lock before it counts
journal rows and holds that lock through the drop. It still refuses while
any row exists.

## Creating Strategies

### Basic Structure

```python
from snapper.strategies.base import BaseStrategy, StrategySignal, StrategyConfig
from snapper.strategies.decorators import register_strategy, create_strategy_process
from snapper.messaging.schemas.data import CandleData


@register_strategy("MyStrategy")
@create_strategy_process(
    process_name="my_strategy_btc",
    default_config={
        "name": "my_strategy_btc",
        "inputs": ["market.kraken.BTC-USD.candles.1h"],
        "outputs": ["BTC-USD"],
        "exchange": "paper",
        "params": {
            "threshold": 0.5,
            "period": 14,
        },
    },
)
class MyStrategy(BaseStrategy):
    """Strategy description in docstring."""

    def __init__(self, config: StrategyConfig) -> None:
        """Initialize strategy."""
        super().__init__(config)
        self.threshold = self.params.get("threshold", 0.5)
        self.period = self.params.get("period", 14)

    async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
        """Process candle and generate signal."""
        candles = self.candle_buffer.get(instrument, [])
        if len(candles) < self.period:
            return None

        closes = [c.close for c in candles]
        current_price = closes[-1]

        if self._should_buy(closes):
            return StrategySignal(
                instrument=instrument,
                side="buy",
                strength=1.0,
                price=current_price,
                reason="Buy condition met",
            )

        if self._should_sell(closes):
            return StrategySignal(
                instrument=instrument,
                side="sell",
                strength=1.0,
                price=current_price,
                reason="Sell condition met",
            )

        return None

    def _should_buy(self, closes: list[float]) -> bool:
        """Buy condition logic."""
        return False

    def _should_sell(self, closes: list[float]) -> bool:
        """Sell condition logic."""
        return False

    async def reset(self) -> None:
        """Reset strategy state (for replay)."""
        pass
```

## Decorators

### `@register_strategy(name)`

Registers strategy class in factory under given name.

```python
@register_strategy("RSIReversion")
class RSIReversion(BaseStrategy):
    ...
```

### `@create_strategy_process(process_name, default_config)`

Creates process wrapper for strategy and registers in process manager.

```python
@create_strategy_process(
    process_name="strategy_rsi_eth_1h",
    default_config={
        "name": "rsi_eth_1h",
        "inputs": ["market.kraken.ETH-USD.candles.1h"],
        "outputs": ["ETH-USD"],
        "exchange": "paper",
        "params": {"period": 14, "upper": 70.0, "lower": 30.0, "cooldown": 2},
    },
)
class RSIReversion(BaseStrategy):
    ...
```

## Strategy Configuration

### StrategyConfig

| Field | Type | Description |
| ----- | ---- | ----------- |
| `name` | string | Unique strategy instance name |
| `strategy_class` | string | Strategy class name |
| `inputs` | list[str] | List of ZMQ topics to subscribe |
| `outputs` | list[str] | List of instruments for signals |
| `exchange` | string | Target exchange (`paper`, `kraken`, `kraken_futures`, `walutomat`) |
| `max_order_base_qty` | number | Maximum base-asset quantity per live order, including closes and flips. Required on live venues and optional for paper. |
| `order_base_qty` | number | Target and per-order base-asset quantity limit (`0 < order_base_qty <= max_order_base_qty`), configurable top-level or in `params.order_base_qty`. Required when opening, increasing, or flipping live exposure (except `oneshot_roundtrip`, which pins `params.quantity` in its journal); pure position reductions and closes toward flat are admitted without `order_base_qty` up to the current position and `max_order_base_qty`. |
| `params` | dict | Strategy-specific parameters |
| `wallet_public_id` | string | Wallet that will execute orders for this strategy. Still defaults to empty and is NOT validated by `StrategyConfig` itself (the dataclass permits unscoped configuration). Process routes validate active operator/wallet grant coverage when both this field and `operator_public_id` are populated; a wallet without an operator is rejected. The trade coordinator drops signals with missing or blank wallet strings before engine/group persistence. Strategies using `create_ai_review_and_await()` also require a non-empty wallet at the caps guard — see "AI delegate consultation" below. |
| `operator_public_id` | string | Trading-identity operator that owns this strategy instance. Empty default; validated against the launching principal's `operator_public_ids` when populated, and used with `wallet_public_id` for active grant and live-output coverage checks. |

### Scoped-strategy reference identities

`operator_public_id` and `wallet_public_id` accept either a concrete
public id or a `label:<name>` reference; the launch-time scope resolver
(`snapper.application.process_manager.strategy_scope`) rewrites each
`label:` value to a canonical UUID against the active operator / wallet
catalogue (fail-closed on a blank, unknown, or ambiguous label).

A strategy can also declare identity references nested inside `params`:

- `REFERENCE_IDENTITY_PARAMS: ClassVar[Mapping[str, str]]` maps a nested
    `params` key to its reference kind (`"operator"`, `"wallet"`, or
    `"user"`). A `label:<name>` value under that key is resolved the same
    way at launch (a nested reference of any kind fails closed when the
    launch has no resolved operator to scope it).
- `SEEDED_IDENTITY_PARAMS: ClassVar[tuple[str, ...]]` names nested keys
    that carry a generate-once UUID7 correlation token; they are minted
    fill-if-empty by the persistence layer, never label-resolved, and
    never rotated once populated.

`HeartbeatConsult` is the canonical scoped strategy — it declares
`REFERENCE_IDENTITY_PARAMS = {"ai_review_user_public_id": "user"}` and
`SEEDED_IDENTITY_PARAMS = ("ai_review_strategy_public_id",)`.

### Candle history warm-up

A strategy that needs historical bars before it can compute indicators overrides
`required_candle_history() -> int` (e.g. `CointegrationPairs` returns its
`lookback_window`). When that value is > 0, `BaseStrategy.start()` prefills the
candle buffer from history BEFORE subscribing to the live feed, so the strategy is
indicator-ready from a cold start instead of waiting that many live periods (a
restart re-warms the same way).

Warm-up is **DB-first** and **opt-in via
`required_candle_history() > 0`**: it reads the persisted plane of each leg's own
timeframe (`get_candles` under the leg's live venue) so the warmed
series is continuous with the live synthesized bars and the read path is
single-source. Only when the persisted plane is short for some leg (e.g. before
the operator has applied the daily backfill) does it fall back to the local
Polygon **crypto daily** cache as a non-canonical bootstrap (logged as such) —
that fallback alone is crypto-scoped and `1d`-only.

- Set `params["warmup_market_type"] = "crypto"` to enable ONLY the non-canonical
  Polygon crypto daily cache fallback for aligned `1d` legs; the DB-first warm-up
  itself runs for any strategy declaring a positive history requirement, with or
  without this param. This keeps a non-crypto strategy from ever loading a crypto
  ticker.
- Set `params["buffer_size"]` (default 100) `>=` the lookback, or warm-up is
  skipped with a warning (no silent under-warm).
- Optional `params["polygon_cache_root"]` (default `data/polygon/cache`) — the
  bootstrap fallback root, used only when the DB is short.
- Candle input legs are warmed from the persisted DB plane under their own
  timeframe (`1h`, `1d`, ...) for single-leg strategies and for multi-leg
  strategies whose legs SHARE one timeframe — mixed-timeframe leg sets skip
  warm-up entirely (live-only fill); only the Polygon crypto cache bootstrap
  fallback is restricted to `1d` legs with `warmup_market_type="crypto"`.
- **Aligned all-or-nothing for multi-leg strategies**: a pair (e.g. cointegration)
  is warmed only if every leg shares at least the required number of common UTC
  days; on any shortfall NO leg is warmed (symmetric live-only fill), so the
  spread can never start date-misaligned. A warm-up error never crashes startup.

Note: warm-up does NOT arm a strategy. For the FET/RENDER daily cointegration
forward test, the spread's per-leg positional alignment is a separate hard
pre-arming gate: it aligns legs by `open_at`, not list position.

### AI delegate consultation

Strategies that consult an AI delegate via
`create_ai_review_and_await()` and then forward the approved
outcome to `emit_signal(outcome=...)` MUST set
`StrategyConfig.wallet_public_id` to a non-empty value. The
trader-coordinator's caps gate
(`TradingCapsEnforcer.guard_with_ai_review_attribution`)
fail-closes early when the engine submission's
`wallet_public_id` is empty:

```text
CapsViolationError: missing_wallet_for_ai_review_attribution
    submission.wallet_public_id required for the strategy AI gate;
    engine state must populate wallet on the submission before
    invoking this guard
```

The error is loud and operator-actionable: it identifies the
exact missing config field. Without `wallet_public_id`, the
engine cannot map the AI delegate's approved trade to a wallet
for cap evaluation (per-user notional / open-orders / quantity
caps key on wallet+user). Strategies without AI attribution use
`guard_service_principal()`, which skips per-user cap evaluation.
On live venues those strategies still need a wallet and are bounded
by `max_order_base_qty` and the per-order EUR notional cap. Live strategies
with AI attribution also require the cited delegate's active trading-caps row.
Paper strategies without AI attribution
may run without a wallet.

The `ai_review_public_id` carried on the published `SignalData`
is transport-only end-to-end through the ZMQ wire. The
companion `ai_review_dispatch_version` (dedup key) is also
transport-only — the strategy citation validator does not
compare it; the bus publisher reads `dispatch_version` from the
cited row at publish time so downstream caps-violation fanout
events are always tagged with the row-of-record version.

### Input Topics

Common formats:

- `market.{exchange}.{instrument}.candles.{timeframe}` — Candle streams
- `market.{exchange}.{instrument}.ticks` — Tick streams
- `market.{exchange}.{instrument}.trades` — Trade streams
- `market.paper.{source_exchange}.{instrument}.{type}` — Paper replay streams from a historical source

Examples:

- `market.kraken.BTC-USD.candles.1h` — Hourly BTC/USD candles from Kraken
- `market.kraken.ETH-USD.ticks` — ETH/USD ticks from Kraken
- `market.paper.polygon.AAPL.trades` — Paper replay of AAPL trade tape from Polygon

### Output Topics (Signals)

Generated automatically:

- Paper: `signals.paper.{instrument}.{strategy_name}`
- Live: `signals.{exchange}.{instrument}.live`

## StrategySignal Structure

```python
@dataclass
class StrategySignal:
    """Trading signal."""

    instrument: str
    side: TradeSide
    strength: float
    reason: str
    price: float
    timestamp: datetime | None = None
```

## Signal-safety convention (MANDATORY)

A signal is an **absolute position target**, never an event. The trade
coordinator maps `(side, strength)` to a signed target
(`desired_units = +strength` for buy, `-strength` for sell) and executes
`delta = desired_units - current_position`, so an in-sync target is a
no-op (`abs(delta) < 1e-12`).

Two rules keep strategies safe across the independent restart domains
(the strategies container can restart while the trade runtime keeps
running, and vice versa):

1. **Express an EXIT as a flat target (`strength=0.0`), NEVER as an
    opposite-side `strength>0` signal.** Use `BaseStrategy.emit_flat(...)`
    (a signal builder — return it from `on_candle`). An opposite-side
    `strength>0` "exit" is an absolute *reversed* target: after an
    at-most-once-dropped entry (engine flat), it opens a naked reversed
    position instead of closing nothing. A flat target against a flat
    engine is a delta no-op — no reversal. A genuine long→short reversal
    is a deliberate signed target, distinct from an exit.

2. **Re-assert the standing target every decision bar** (opt in via
    `reasserts_targets()` returning `True`). Because the same target is a
    delta no-op, re-asserting is idempotent on the trade side and
    self-heals a dropped signal *within a session*. This does NOT recover
    a standing target after a process restart (the map starts empty and
    is repopulated from the first live decision) — restart discipline
    (start flat; flatten after any restart) covers that until venue-truth
    position reconciliation lands.

`RSIReversion` and `MACDCrossover` default to `long_only=True`, clamping a
would-be short to `emit_flat` so they never emit a negative target.
`CointegrationPairs` already exits with `strength=0.0` and re-asserts a
standing ENTRY as one paired group (atomicity preserved); a flat EXIT is
re-asserted as independent per-leg flats (flattening needs no cross-leg
coordination, and a flat paired group every bar would churn broken
zero-leg groups). Re-assertions are repriced to each leg's current close
and never overwrite the standing decision. Direct `emit_signal` callers
(e.g. an AI-consult heartbeat) bypass the bar-driven re-assert by design.

On a live venue, a target other than flat is stored before it is published,
because the stored row proves which fills belong to the strategy. If it can't be
stored, it raises and is not published. A flat target is published first, so a
failed or hung write never blocks an exit. Paper always publishes first.

A write gets 10 seconds. After that it counts as failed, so the strategy goes on
with the next bar. Its heartbeat reports `signal_write_hung` until a later signal
is stored, but not longer than two hours after the last such write. The row can
still reach the database afterwards. Its public ID is unique, so it can't appear
twice.

On a live venue, candle arrival time is captured before `on_candle` runs so a
slow callback cannot make an on-time bar appear late. When a live candle closed
more than five minutes ago (`LIVE_ENTRY_CANDLE_MAX_AGE`, overridable per
strategy via positive finite `params["max_live_entry_candle_age_seconds"]`) or
carries an unverified close age (unrecognized timeframe or naive `open_at`),
the candle still updates the buffer and runs `on_candle`, and any flat closing
target (`strength=0.0`, including bar-driven flat exit re-assertions) or proven
position reduction passes through unchanged. Opposite-side flips are flattened
to `strength=0.0` so the existing position closes without opening the reversed
leg, repeats of an already-held target or idle re-assertions stay silent without
false alerts, and blocked openings or position increases log a `WARNING` and
publish a `late_candle_entry_skipped` notice on `bus.strategy_late_candle_entry`
(deduplicated per strategy, instrument set, and candle window). Paper mode and
replay / backtest runs are never guarded.

## Built-in Strategies

### RSIReversion

Mean-reversion strategy based on RSI.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `period` | 14 | RSI period |
| `upper` | 70.0 | Overbought threshold (sell) |
| `lower` | 30.0 | Oversold threshold (buy) |
| `cooldown` | `0` (class fallback) / `2` (registered process preset) | Candles between signals |

**Logic:**

- Buy when RSI <= lower **or** RSI was at or below `lower` on the
  previous candle (`r_prev <= lower`) and price has since reversed
  upward.
- Sell when RSI >= upper **or** RSI was at or above `upper` on the
  previous candle (`r_prev >= upper`) and price has since reversed
  downward.
- The previous-threshold + reversal branch lets the strategy
  capture exits that miss the strict edge-touch but confirm via
  price action.

```python
from snapper.strategies.rsi import RSIReversion
```

### MACDCrossover

Trend-following strategy based on MACD.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `fast` | 12 | Fast EMA |
| `slow` | 26 | Slow EMA |
| `signal_period` | 9 | Signal line EMA period |

**Logic:**

- Buy when MACD histogram crosses from negative to positive
- Sell when histogram crosses from positive to negative

```python
from snapper.strategies.macd import MACDCrossover
```

### Cointegration

Pairs trading strategy based on cointegration. Trades the spread
between two cointegrated instruments, entering when the z-score
crosses `entry_threshold` and exiting on mean reversion past
`exit_threshold`.

The spread aligns the two legs **by `open_at`** (the days both legs have a bar),
never by list position — a live feed delivering one leg's bar before the other
cannot desync the regression. A signal fires only when the triggering candle is
**both legs' current bar** (`open_at == latest common day == latest seen`), so the
z-score and both legs' order prices are always the same executable day; the
completing (second-arriving) leg of each period carries the signal. At most one
new decision group is emitted per `open_at` interval (hourly or daily according
to the input timeframe), and no new decision fires at/under the warm-up
high-water mark (prefilled history is context, not tradeable). This matches the
date-aligned daily backtest.

```python
from snapper.strategies.cointegration import CointegrationPairs
```

`CointegrationPairs` is the canonical 2-leg consumer of
`MultiLegSpreadMixin` — its 2-leg invariants are enforced by
`self._init_legs(expected_count=2)` and `instrument1` / `instrument2`
are backwards-compatible aliases for `self.legs[0]` / `self.legs[1]`.
It declares `PAIRED_EXECUTION_POLICY = SIMULTANEOUS`, so its
entry/exit pairs emit as one synchronized paired-execution group.
See the next section for the generalized N-leg API.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `beta` | 0.05 | Hedge ratio between legs (long leg − beta × short leg) |
| `entry_threshold` | 2.0 | Z-score threshold for entry (in standard deviations) |
| `exit_threshold` | 0.5 | Z-score threshold for mean-reversion exit |
| `lookback_window` | 50 | Window length for rolling spread statistics |
| `min_data_points` | 30 | Minimum buffered candles before any signal is emitted |

Two processes register this class out of the box:
`strategy_cointegration_btc_eth` trades hourly BTC-USD/ETH-USD paper
candles with the defaults above, and
`strategy_cointegration_fet_render` is a forward-test preset that
trades daily FET-USD/RENDER-USD paper candles with a screened hedge
ratio (`beta=0.257463`, `lookback_window=60`). It opts into the Polygon
crypto daily warm-up fallback and sets `buffer_size=100`, so a
fresh default process can prefill the 60-bar spread window from the
persisted 1d history (falling back to the local Polygon crypto cache
only when the DB plane is short for a leg).

### HeartbeatConsult

A paper-only heartbeat that emits one AI-delegate CONSULT per completed
candle to exercise the AI-review / consult wake path end-to-end (strategy
-> `ai_reviews` -> MCP-delegate wake -> decision -> resume). On an
approved decision it publishes a signal whose strength is the
configurable `heartbeat_signal_strength` param: the default `0.0` stays
target-flat (the emit + AI-review attribution path runs without ever
opening a position), while a value in `[0.0, 1.0]` opens an actionable
paper long so the full signal -> order -> fill -> position plane is
exercised. When `flatten_on_reject` is `true` (default), a
`RESOLVED_REJECTED` outcome emits an unattributed target-flat signal
(`strength=0.0`, no AI-review citation) so held paper positions flatten
while flat state remains a no-op; timeouts emit nothing, and
`HeartbeatConsultLive` keeps live exits strictly in its wallet guard.
The constructor rejects any non-paper exchange and requires a
scoped config (both `wallet_public_id` and `operator_public_id`), and
validates `ai_review_user_public_id` / `ai_review_strategy_public_id` as
canonical UUID7 fail-fast.

The consult round runs DETACHED from the listen loop: `on_candle`
spawns the round and returns immediately, so the strategy keeps
draining feed heartbeats and its health lag never absorbs the decision
deadline (raising `ai_review_deadline_seconds` has no alerting side
effects). At most one round is in flight; `stop`/`reset` cancel it.
Each consult's `signal_envelope` carries the proposed action plus a
self-contained `market` snapshot (SMA 20/50, Wilder RSI 14, 1-bar and
24-bar percent changes, 24-bar high/low, 24-bar realized volatility)
computed from the trailing 200 complete persisted bars bounded at the
trigger window; `null` market fields mean that indicator is still
warming up. A sibling `macro` snapshot reads complete persisted 1m
`kraken_equities` candles for the selected CME equity-index contract,
read at the consult time. The section is omitted when the newest candle is
from before the last session while CME is closed, or from before the
previous session while it is open. It carries exactly
`symbol`, `as_of` (the time of the newest candle), `age_minutes`, `session`, `change_1h_pct`,
`change_since_session_open_pct`, and `realized_vol_24h_pct`, with a
presence-only `stale: true` field on an incident. The percentage fields
compare the latest complete print with the print at least one hour
earlier and with the current CME session's opening price; realized
volatility is the population standard deviation of one-minute simple
returns from the 24 wall-clock hours ending at the last print.
`age_minutes` is computed at envelope-build time from the newest candle's
persisted bus timestamp, never copied from stored metadata.

The shared CME calendar classifies the macro session as `open`, `closed`,
or `halted`. When CME is open and `age_minutes` exceeds
`macro_stale_after_minutes`, the snapshot reports `session: "halted"`,
adds `stale: true`, and sets all three percentage/volatility values to
`null`. During the daily break, weekend, or a scheduled holiday closure,
it instead reports `session: "closed"` without a `stale` key and keeps
the old last print as the calculation anchor, its honest age, and all
available derived values. The configured contract is never replaced by
a crypto proxy during a closure. Market and macro construction are
independently fail-soft, so a read or calculation error omits only the
affected section and never prevents the consult.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `ai_review_user_public_id` | `""` | UUID7 of the strategy owner stamped on review rows; accepts a `label:<username>` reference (declared reference-identity param). |
| `ai_review_strategy_public_id` | `""` | Stable UUID7 identifying this strategy instance; seeded-once (minted fill-if-empty), never label-resolved. |
| `ai_review_deadline_seconds` | `25` | Per-round decision deadline, bounded `[5, 300]`. |
| `heartbeat_signal_strength` | `0.0` | Approved-round emit strength, bounded `[0.0, 1.0]`; `0.0` = target-flat. |
| `flatten_on_reject` | `true` | When `true`, `RESOLVED_REJECTED` emits an unattributed target-flat signal (`strength=0.0`) so held paper positions flatten instead of remaining frozen; timeouts and `HeartbeatConsultLive` are unaffected. |
| `macro_contract_symbol` | `"MNQ"` | CME product root or full contract symbol used for the macro snapshot. A root follows the quarterly contracts automatically; a full symbol such as `MNQH7-CME` pins one contract and never rolls. |
| `macro_stale_after_minutes` | `10.0` | Maximum healthy age for the newest complete 1m candle while CME is open. Exceeding it marks the session halted and suppresses derived values; scheduled closures are exempt. |

```python
from snapper.strategies.heartbeat_consult import HeartbeatConsult
```

The registered paper process is `strategy_heartbeat_consult_btc_1h`
(1h BTC-USD candles).

### HeartbeatConsultLive

The live variant of `HeartbeatConsult`. It rejects the paper exchange and
trades exactly one instrument with a fixed lot (`order_base_qty`).

**Entries** need an AI approval. While the wallet is empty, each completed
candle opens one consult. Anything other than an approval, including a
timeout, is a veto. An approval is also discarded when a newer window has
arrived, the window closed more than 5 minutes ago, the wallet is no longer
empty, the newest 1m price is older than 5 minutes, or the lot costs more
than `max_entry_notional`.

**Exits** never wait for AI or for an input candle. A guard loop reads the
wallet and, while tracking an entry, the newest 1m price every minute. It
latches the exit once the position reaches `max_hold_hours` or the fresh
price falls `stop_loss_pct` percent below the entry, even if it cannot verify
ownership on that pass. The reason remains latched until the entry ends.

**The wallet must be dedicated. Do not trade in it by hand while the strategy
runs.** A flat target closes the whole wallet position. The strategy
therefore refuses to enter while the wallet holds any other position, any
open order, or more than one lot.

It sells only what its own AI-approved buys still hold according to the
recorded fills, including a lot left by a restart with a working order.
Every outflow of the same asset counts against that record, including
sales on retired pairs. A hand buy can make the position larger than the
record. The guard reports the discrepancy and holds the flat target until
it can verify ownership. It also holds the flat target while the wallet is
unreadable.

The guard repeats the flat target for a proven position. When the fills
still show an open lot and the wallet position is zero, it attempts up to
three flat targets in that state because the engine may have the fill.
After those attempts, it reports `position_unguarded` and blocks new entries
pending reconciliation. Exits resume if the proven position reappears.

**Disabling the process stops its exits**, so close the position first.

While blocked, or when an exit does not settle, the strategy heartbeat
reports WARNING with `meta.degraded_reason`, which triggers the
system-degradation alert. `meta.degraded_code` names the kind of problem.
`exit_unsettled` pages again until the exit completes. A working order that
outlasts the ten-minute entry settle grace with neither a position nor a
recorded lot is reported as `foreign_inventory`.

It takes the `HeartbeatConsult` parameters except
`heartbeat_signal_strength`, which has no effect here, plus:

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `max_hold_hours` | `24` | Wall-clock hold before the time exit, bounded `[1, 720]`. |
| `stop_loss_pct` | `3.0` | Stop distance below the entry price in percent, at most `50`. |
| `max_entry_notional` | `20.0` | Entry ceiling in quote currency. Keep it below the server-side order cap, so a price rise does not push the closing order over that cap. |

The registered process is `strategy_heartbeat_consult_live_btc_eur_1h`
(1h BTC-EUR candles). It is registered disabled.

## Proprietary strategies

When the proprietary submodule is present, additional strategy classes
live under `proprietary/src/strategies`. They are registered by their
modules and use the same `BaseStrategy` and process-wrapper contracts as
open-source strategies. Ignore `proprietary/plans` and
`proprietary/memory` historical notes unless a current README explicitly
points to them as live docs.

### SPYBTCMomentum

`SPYBTCMomentum` is a cross-asset momentum strategy: completed/current
SPY hourly movement drives same-direction BTC signals. It does **not**
trade a correlation spread and does **not** emit SPY orders.

The default paper process subscribes to 1-minute SPY and BTC candles,
aggregates both into hourly bars, and emits at most one BTC signal per
UTC hour during the configured US session window. A positive SPY return
above `spy_threshold` emits `BUY` on BTC; a negative SPY return below
`-spy_threshold` emits `SELL` on BTC. Signal price comes from the
current BTC hourly aggregate.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `spy_threshold` | `0.002` | Absolute SPY hourly return threshold before a BTC signal can fire. |
| `us_session_start_utc` | `14` | Inclusive UTC hour at which signals may start. |
| `us_session_end_utc` | `21` | Exclusive UTC hour at which signals stop. |
| `spy_instrument` | `SPY` | Instrument identifier used to route incoming SPY candles. |
| `btc_instrument` | `BTC-USD` | Target BTC instrument emitted in `StrategySignal.instrument`. |

### ParlayCascade

`ParlayCascade` is a sequential N-leg compounding strategy. It uses
`MultiLegSpreadMixin` for the ordered leg roster, but it does not open
all legs at once. It starts on leg 0 only after the trailing-window drift
gate clears, then advances through the configured legs one at a time.

Each active leg exits by one of three paths:

1.  Favourable move reaches `tp_pct`: exit the current leg. If another
    leg remains, the callback returns `[exit_current, enter_next]` so the
    handoff uses the multi-leg list return contract. Note:
    `ParlayCascade` does not currently declare
    `PAIRED_EXECUTION_POLICY`, so this two-signal handoff only works on
    the backtest recording path; on the live/paper ZMQ path
    `BaseStrategy` fail-closes an undeclared multi-leg group with
    `ValueError` at emission and the strategy's listen loop stops (see
    "Signal pairing semantics"). Declaring
    `PairedExecutionPolicyEnum.SEQUENTIAL_HANDOFF` on the class is
    required before the registered paper process
    (`parlay_cascade_btc_eth_sol`) can emit the handoff.
2.  Adverse move reaches `sl_pct`: exit the current leg, mark the
    cascade busted, and start the cooldown.
3.  `max_bars_per_leg` candles elapse: exit the current leg as a
    timeout bust and start the cooldown.

The `min_edge_bps` gate is measured over `lookback_window` candles on
leg 0. For long entries, positive drift is favourable; for short
entries, the sign is flipped so positive still means "edge in our
favor". After a bust, `cooldown_bars` candles must drain before the next
attempt can start. A successful full cascade moves to complete state
without cooldown and then returns to idle on the next eligible cycle.

**Parameters:**

| Parameter | Default | Description |
| --------- | ------- | ----------- |
| `tp_pct` | `0.01` | Per-leg take-profit threshold as a fraction. Must be positive. |
| `sl_pct` | `0.01` | Per-leg stop-loss threshold as a fraction. Must be positive. |
| `max_bars_per_leg` | `24` | Per-leg timeout in candles. Must be positive. |
| `entry_side` | `buy` | Direction used for every leg entry; `sell` inverts favourable/adverse tests. |
| `lookback_window` | `20` | Number of trailing candles used by the drift edge gate. |
| `min_edge_bps` | `5.0` | Minimum favourable drift, in basis points, required before leg 0 can enter. |
| `cooldown_bars` | `4` | Number of candles to wait after a bust before another attempt. |

## Multi-leg / N-leg basket strategies

Snapper ships a reusable mixin for strategies that emit synchronized
signals across N legs (pair-trades, baskets, calendar spreads,
cross-exchange arb). The 2-leg cointegration strategy is the
canonical consumer; the same mixin generalizes to N ≥ 2.

```python
from snapper.strategies.multi_leg import MultiLegSpreadMixin, resolve_legs
```

### Two invocation shapes

`resolve_legs(config, expected_count=None)` accepts either:

1.  **Live ZMQ process** — `inputs` is a length-N list of market-data
    candle topics, one per leg. Leg instruments are parsed from each
    topic via `parse_market_topic`.

    ```python
    config = StrategyConfig(
        name="basket_btc_eth_sol",
        inputs=[
            "market.paper.kraken.BTC-USD.candles.1h",
            "market.paper.kraken.ETH-USD.candles.1h",
            "market.paper.kraken.SOL-USD.candles.1h",
        ],
        outputs=["BTC-USD", "ETH-USD", "SOL-USD"],
        ...
    )
    legs = resolve_legs(config, expected_count=3)
    ```

2.  **Direct-DB backtest** — `DirectDbEngine` synthesises a single
    `candles.{exchange}.synthetic.{timeframe}` input and passes the
    leg instruments through `outputs`.

    ```python
    config = StrategyConfig(
        name="basket_btc_eth_sol",
        inputs=["candles.kraken.synthetic.1h"],
        outputs=["BTC-USD", "ETH-USD", "SOL-USD"],
        ...
    )
    legs = resolve_legs(config, expected_count=3)
    ```

`resolve_legs` raises `ValueError` if neither shape matches or if
`expected_count` is set and the resolved tuple has the wrong length.

### Mixin API

Subclassing both `BaseStrategy` and `MultiLegSpreadMixin` gives you:

| Attribute / method | Purpose |
| ------------------ | ------- |
| `self.legs: tuple[str, ...]` | Resolved leg instruments in declaration order. Populated by `self._init_legs(expected_count=N)` from `__init__`. |
| `self._partner_legs(current)` | Tuple of leg names other than `current`, in declaration order. |
| `self._partner_prices(current)` | `{leg: last_close}` for partners with at least one buffered candle. Partners with empty buffers are omitted (same warmup gate as 2-leg cointegration). |
| `self._build_partner_signals(current, builder)` | Pure builder: calls `builder(leg, last_close)` for each buffered partner and returns the resulting `list[StrategySignal]`. The host strategy concatenates these after its primary signal and returns `[primary, *partners]` from `on_candle`; `BaseStrategy` validates the group before sending its legs sequentially (see "Signal pairing semantics"). No side-channel queue. |

### Worked example — 3-leg equal-weight basket

The strategy builds its partner legs with `_build_partner_signals` and
returns the whole group as `[primary, *partners]` from `on_candle`.
`BaseStrategy` validates the complete group before emission or backtest
recording. The live/paper path sends separate ZMQ frames with a shared group
descriptor; `process_time_batch` simulates each leg independently. The example
illustrates the callback shape, not execution or sizing parity between paths.
Its relative-price deviation is not a volatility-normalized statistical z-score.

```python
from snapper.messaging.schemas.data import CandleData
from snapper.core.types import PairedExecutionPolicyEnum, TradeSide
from snapper.strategies.base import BaseStrategy, StrategyConfig, StrategySignal
from snapper.strategies.base import StrategySignalResult
from snapper.strategies.decorators import register_strategy, create_strategy_process
from snapper.strategies.multi_leg import MultiLegSpreadMixin


@register_strategy("EqualWeightBasket")
@create_strategy_process(
    process_name="basket_btc_eth_sol",
    default_config={
        "name": "basket_btc_eth_sol",
        "inputs": [
            "market.paper.kraken.BTC-USD.candles.1h",
            "market.paper.kraken.ETH-USD.candles.1h",
            "market.paper.kraken.SOL-USD.candles.1h",
        ],
        "outputs": ["BTC-USD", "ETH-USD", "SOL-USD"],
        "exchange": "paper",
        "params": {"lookback_window": 50, "z_entry": 2.0, "z_exit": 0.5},
    },
)
class EqualWeightBasket(BaseStrategy, MultiLegSpreadMixin):
    """Z-score each leg vs the basket mean and rebalance when it diverges."""

    PAIRED_EXECUTION_POLICY = PairedExecutionPolicyEnum.SIMULTANEOUS

    def __init__(self, config: StrategyConfig) -> None:
        super().__init__(config)
        self.lookback_window = int(self.params.get("lookback_window", 50))
        self.z_entry = float(self.params.get("z_entry", 2.0))
        self.z_exit = float(self.params.get("z_exit", 0.5))
        self._init_legs(expected_count=3)

    async def on_candle(
        self, instrument: str, candle: CandleData
    ) -> StrategySignalResult:
        partner_prices = self._partner_prices(instrument)
        if len(partner_prices) < len(self.legs) - 1:
            return None

        basket_mean = (candle.close + sum(partner_prices.values())) / len(self.legs)
        z = (candle.close - basket_mean) / basket_mean

        if abs(z) < self.z_entry:
            return None

        side: TradeSide = "sell" if z > 0 else "buy"
        primary = StrategySignal(
            instrument=instrument,
            side=side,
            strength=min(1.0, abs(z) / self.z_entry),
            price=candle.close,
            reason=f"basket_z={z:+.2f}",
        )
        opposite: TradeSide = "buy" if side == "sell" else "sell"
        partners = self._build_partner_signals(
            instrument,
            lambda leg, price: StrategySignal(
                instrument=leg,
                side=opposite,
                strength=primary.strength,
                price=price,
                reason=f"basket_partner_of_{instrument}",
            ),
        )
        return [primary, *partners]
```

### Signal pairing semantics

A strategy callback (`on_candle` / `on_tick` / `on_trade`) returns its
legs directly: `None`, a single `StrategySignal`, or a
`list[StrategySignal]` in the order the strategy chooses. There is no
side-channel queue. `BaseStrategy` normalizes the return to a list and
runs a **fail-closed group preflight** at the callback boundary before
anything is published or recorded:

- every entry must be a `StrategySignal`;
- no two legs may share an instrument;
- every leg's instrument must map to a configured output topic;
- a multi-leg group on a **live** (non-paper) exchange is rejected
  outright unless `PAIRED_EXECUTION_GUARD_ENABLED` is true — the
  fail-closed gate that keeps real-money spreads dark until the
  paired-execution guard is deliberately switched on.

If any check fails the whole group is rejected (the call raises) and
**nothing is emitted** — a malformed multi-leg return can never leave one
leg of a spread naked. On success, `_listen_loop` emits each leg in order
and `process_time_batch` records each leg. Group validation is shared, but
transport and fill semantics differ: see the live-execution fidelity boundary
in [backtesting.md](backtesting.md).

Every multi-leg strategy **must declare a coordination policy** via the
`PAIRED_EXECUTION_POLICY` class attribute
(`PairedExecutionPolicyEnum.SIMULTANEOUS` for same-instant spreads, as
`CointegrationPairs` declares, or `SEQUENTIAL_HANDOFF` for
exit-then-enter chains); emitting a `list[StrategySignal]` without one
raises `ValueError`. On emission `BaseStrategy` stamps the group with a
shared `paired_group_id` (uuid7), `paired_group_size`, per-leg
`paired_group_index`, the declared `paired_group_policy`, and a
canonical `paired_group_key` — the descriptors the paired-execution
guard correlates on.

> **Scope — validation and correlation.** Preflight rejects malformed groups
> before publishing any leg. Valid legs are separate awaited ZMQ sends; a
> send failure or dropped frame can leave only part of a group delivered.
> Neither publication nor venue execution is atomic. If one leg rejects,
> partially fills, or fills late, exposure is still possible because the
> two legs are independent sends to independent executors/coordinators
> (and at N≥2 instances the legs can be owned by *different*
> coordinators, since the shard key includes the instrument). Venue-side
> atomicity is the **paired-execution guard**'s job: group-id
> correlation through an arming barrier, halt-both-shards on one-leg
> failure/timeout, and compensating reduce-only flattens. The guard is
> implemented but ships dark — with `PAIRED_EXECUTION_GUARD_ENABLED`
> false (the default) `BaseStrategy` refuses to emit live multi-leg
> groups entirely, while paper multi-leg is always allowed. Operator
> surface: `GET /api/paired-execution/incidents` and
> `POST /api/paired-execution/groups/{id}/terminalize` — see
> [docs/paired-execution.md](paired-execution.md).

### When NOT to use the mixin

- Single-leg strategies (RSI, MACD, VWAP) — there are no partners
  to pair with; subclassing the mixin adds no value.
- Strategies whose legs use heterogeneous timeframes — `legs` assumes
  one timeframe per strategy process. Run one process per timeframe
  and coordinate via signals.
- Calendar spreads where one leg trades on a derived feed
  (e.g. funding-rate vs spot) — the input topic shape doesn't fit
  `resolve_legs`; subclass `BaseStrategy` directly.

## Data Access

### Candle Buffer

```python
async def on_candle(self, instrument: str, candle: CandleData) -> StrategySignal | None:
    candles = self.candle_buffer.get(instrument, [])

    recent = candles[-20:]

    import pandas as pd
    closes = pd.Series([c.close for c in candles])
```

### CandleData

```python
from snapper.messaging.schemas.data import CandleData
```

**Fields:**

| Field | Type | Description |
| ----- | ---- | ----------- |
| `type` | string | `"candle"` |
| `instrument` | string | Trading pair symbol (e.g. `BTC-USD`) |
| `exchange` | string | Source exchange |
| `timeframe` | string | Candle duration (`1m`, `1h`, `1d`, ...) |
| `open_at` | datetime | Exchange-provided candle interval start time |
| `open` | float | Opening price |
| `high` | float | High price |
| `low` | float | Low price |
| `close` | float | Closing price |
| `volume` | float | Total traded volume |
| `vwap` | float \| None | Volume-weighted average price (optional) |
| `trades` | int \| None | Number of trades in the candle (optional) |
| `complete` | bool | `True` marks the final bar for its window; `False` marks a provisional intra-minute update of a still-forming "living" bar (default `True`) |

> Note: strategies receiving non-final bars (`complete == False`) may want
> to gate signal logic on `candle.complete` so they act only on closed
> candles and ignore provisional intra-minute updates.

## Technical Indicators

### RSI

```python
from snapper.indicators.rsi import rsi
import pandas as pd

closes = pd.Series([c.close for c in candles])
rsi_values = rsi(closes, period=14)
current_rsi = rsi_values.iloc[-1]
```

### MACD

```python
from snapper.indicators.ta_lib_adapter import macd

macd_line, signal_line, histogram = macd(closes, fast=12, slow=26, signal=9)
```

### TA-Lib (via adapter)

```python
from snapper.indicators.ta_lib_adapter import rsi, macd
```

## Configuration Validation

Framework automatically validates:

1.  **Strategy name** — cannot be empty
2.  **Inputs** — at least one required
3.  **Outputs** — at least one instrument must be defined
4.  **Exchange** — must be one of: `paper`, `kraken`, `kraken_futures`, `walutomat`
5.  **Instruments** — must be available on selected exchange
6.  **Paper/live mixing** — mixing paper inputs with live exchange not allowed
7.  **Live order cap** — `max_order_base_qty` must be a positive, finite number for a live strategy. Paper strategies may omit it.

## Strategy Lifecycle

```mermaid
flowchart TB
    Init["__init__()"] --> Start["start()"]
    Start --> Loop

    subgraph Loop["Listen loop"]
        Receive["Receive message"] --> Process["on_candle() / on_tick() / on_trade()"]
        Process -->|StrategySignal| SignalOut["StrategySignal"]
        Process --> Receive
    end

    Loop --> Stop["stop()"]
    Stop --> Teardown["__del__"]
```

`BaseStrategy` does not expose a separate `cleanup()` hook —
teardown happens in `stop()` (cancel heartbeat + listen tasks,
unsubscribe inputs, close the ZMQ publisher + context) and the
implicit `__del__` (cancel any surviving tasks, close
subscriber/publisher sockets, terminate the ZMQ context).

## Running Strategies

### Via Process Manager (recommended)

Strategies are automatically managed by the server:

```bash
snapper server
```

Strategies can be enabled/disabled in the dashboard.

### Standalone (for testing)

```python
import asyncio
from snapper.strategies.factory import StrategyFactory
from snapper.strategies.base import StrategyConfig

# Importing the strategy module fires the @register_strategy
# side effect that populates the factory's registry. Snapper's
# strategies/__init__.py is intentionally empty (no re-exports
# per project convention), so each concrete strategy must be
# imported by hand before the factory can resolve it by name.
import snapper.strategies.rsi  # noqa: F401  # register RSIReversion

config = StrategyConfig(
    name="test_rsi",
    strategy_class="RSIReversion",
    inputs=["market.kraken.BTC-USD.candles.1h"],
    outputs=["BTC-USD"],
    exchange="paper",
    params={"period": 14, "upper": 70, "lower": 30},
)

factory = StrategyFactory()
strategy = factory.create_strategy(config)

async def main() -> None:
    # `BaseStrategy.start()` is non-blocking — it wires sockets and
    # spawns the listen + heartbeat tasks, then returns. Keep the
    # event loop alive while the background tasks process data.
    await strategy.start()
    try:
        await asyncio.Event().wait()  # block until Ctrl-C / cancel
    finally:
        await strategy.stop()

asyncio.run(main())
```

## Testing Strategies

### Unit Tests

```python
import pytest
from snapper.strategies.rsi import RSIReversion
from snapper.strategies.base import StrategyConfig
from snapper.messaging.schemas.data import CandleData


@pytest.fixture
def rsi_strategy() -> RSIReversion:
    config = StrategyConfig(
        name="test_rsi",
        strategy_class="RSIReversion",
        inputs=["market.kraken.BTC-USD.candles.1h"],
        outputs=["BTC-USD"],
        exchange="paper",
        params={"period": 14, "upper": 70, "lower": 30},
    )
    return RSIReversion(config)


async def test_buy_signal_on_low_rsi(rsi_strategy: RSIReversion) -> None:
    # Prepare data with low RSI
    ...
    signal = await rsi_strategy.on_candle("BTC-USD", candle)
    assert signal is not None
    assert signal.side == "buy"
```

### Backtesting

For `BacktestConfig` runs, `direct_db` instantiates strategies with a
synthetic input prefix (`candles.{exchange}.synthetic.{timeframe}`),
while `zmq_replay` publishes
`market.{exchange}.{instrument}.candles.{timeframe}` on a private
broker. The separate `paper_feed_publisher` replay process is the path
that uses the dedicated `market.paper.{source_exchange}...` topic shape:

```python
default_config={
    "inputs": ["market.paper.kraken.BTC-USD.candles.1h"],
    "exchange": "paper",
    ...
}
```

`replay.*` is not a valid ZMQ topic — `BaseStrategy._listen_loop`
filters incoming frames to `market.*` and routes them through
`BaseStrategy._dispatch_market_data`. The canonical builder is
`market_topic(...)` in `src/snapper/messaging/topics/builders.py`;
paper topics are built by passing `exchange="paper"` together with
the venue under `source_exchange=...` (there is no separate
`paper_market_topic` symbol).

## Trailing Stop Plans

Trailing stops are server-side evaluated execution plans that ratchet a
stop price as the market moves favorably and fire a market close when
the stop is breached. Attach a trailing stop to an open
`position_cycle` via `POST /api/trailing-stops` (see `docs/api.md`).

### Parameters

| Field | Type | Bounds | Meaning |
|---|---|---|---|
| `trailing_pct` | float | `0 < x < 100` | Distance from peak price, as percentage. `5.0` means "trigger 5 % below the highest favorable price seen". |
| `min_lock_pct` | float | `0 <= x < 100` (default 0) | Profit threshold the market must cross before the trailing stop arms. `0` means "arm immediately on attach"; `5.0` means "wait until price has moved 5 % in your favor before tracking a stop". |

### Behavior

- **Peak ratchet:** every tick where the last price moves favorably
  updates the peak; the stop level recomputes as
  `peak * (1 - trailing_pct/100)` for longs or
  `peak * (1 + trailing_pct/100)` for shorts.
- **Stop monotonicity:** for longs, the stop only moves UP (never
  down); for shorts the stop only moves DOWN. An adverse tick never
  loosens the stop.
- **min_lock dead zone:** while `min_lock_pct > 0` and the market has
  not yet crossed that threshold, the trailing stop is attached and
  armed but NOT tracking — a close is NOT emitted no matter how far
  the price moves against you. A decision warning is logged on the
  `trailing_stop_created` row at create time.
- **Single trailing stop per cycle:** enforced by the partial unique
  index `uq_ep_active_trailing_stop_per_cycle`. A second create on
  the same open cycle returns HTTP 409.
- **Cycle close sweeps the plan:** if the cycle closes externally
  (reconciliation flat, manual close, bracket fill),
  `_sweep_cycle_closures()` cancels the trailing stop on the next
  clock tick.
- **Checkpoint persistence:** `peak_price` and `current_stop` are
  persisted every 10 s via the plan-executor checkpoint loop. On
  restart, state is restored and `peak_price` is floored at
  `entry_price` (long: `max(peak, entry)`; short: `min(peak, entry)`).
- **Downtime semantics:** after restart, the first received tick is evaluated
    against recovered state. A breach fires only if that tick satisfies the
    stop condition; a crossing and recovery entirely during downtime is not
    replayed. Uncheckpointed peak changes can also be lost. There is no placed
    trailing-stop order on the exchange — the evaluator is server-side.

### Interaction with brackets

After a bracket or trailing stop commits its closing command, the executor
activates the plan and links the child order in one database revision. If
that write fails, the next breach retries the link using the original close.
Startup checks the committed command before evaluating another tick. It can
also activate an older armed plan that already links to its own closing
command. A linked plan never enqueues a second close.

A position cycle may carry both a `bracket` and a `trailing_stop`
plan at the same time (the two partial unique indexes are disjoint
per `plan_type`). Whichever fires first closes the cycle; the other
is swept by the cycle-close handler.

### Limitations

- `entry_price` and `total_quantity` are frozen at attach time.
  Dollar-cost averaging (scaling into a position) requires
  `POST /cancel` + re-attach after the new average is known.
- No exchange-side native trailing stops — every decision is made by
  `PlanExecutorService` against live ticks.
- Requires an instrument capability row with `supports_reduce_only`, like
    brackets. Admission uses the persisted capability matrix rather than a
    hard-coded futures-only venue list.
- No breakeven-move feature (ratchet stop to entry after N % profit).
- No time-based activation (arm after N minutes regardless of price).
- Requires a running plan executor and an accessible open position cycle.
    Orphan-cycle inspection and cleanup endpoints are implemented; see
    [architecture.md](architecture.md#execution-plans).

## Cross-asset market-data pattern

Snapper enables strategies to subscribe to a market-data-only feed
(``SymbolExchangeCapability.can_trade=False``) and emit signals whose
target is an execution-capable instrument on a different venue.
Kraken FCM index futures (``kraken_equities``) are the primary driver:
they have no order API, and the default public feed publishes
~10-minute-delayed candles + ticks. When the
``kraken_equities_realtime_ws_enabled`` DB setting is on and the
authenticated realtime WS token mint succeeds, the feed is realtime
instead; on any token/auth failure the publisher falls back to the
public delayed feed. Ticks carry ``TickData.is_delayed`` accordingly.

### Rules

- Strategies MAY subscribe to any combination of ``can_market_data=True``
  topics regardless of the ``can_trade`` state of the source instrument.
- Every emitted ``StrategySignal.instrument`` MUST point at an
  ``can_trade=True`` instrument on the strategy's configured ``exchange``.
  Snapper's order-entry capability guard
  (``snapper.server._capability_guard.require_tradable``) rejects
  submits against ``can_trade=False`` pairs with HTTP 422
  ``error_code='instrument_market_data_only'`` — the signal would be
  dropped before reaching the venue.
- Tick-driven strategies that consume delayed feeds MUST gate on
  ``TickData.is_delayed=True`` before treating the price as current.
  Candle-driven cross-asset strategies inherit the source-feed latency
  implicitly; document the lag in the live runbook.
- Output-coverage enforcement at startup: whenever ``operator_public_id``
  is populated on the process config, the launch path resolves the wallet
  (an explicit ``wallet_public_id`` passes through; an empty one is
  auto-resolved to the operator's single accessible wallet, failing the
  launch if zero or several match) and then
  ``enforce_strategy_outputs_covered`` checks that every instrument in
  ``StrategyConfig.outputs`` falls within the operator's active scope
  grants — a config with only `operator_public_id` populated does not skip the
  check. Coverage applies to live outputs only (paper-exchange configs return
  early), and the fully-unscoped paper path (neither field set) is still
  permitted for backwards compatibility on the REST start route; live
  launches without an operator are rejected.

### Reference implementation

See ``src/snapper/strategies/examples/tradfi_observe_crypto_execute.py``
for a minimal EMA-crossover strategy that observes
``MNQM6-CME`` on ``kraken_equities`` and targets ``BTC-USD`` on
``kraken``. The file is NOT registered with the process registry —
it ships as a copy-paste starting point. Activation steps live in the
module docstring; ``tests/meta/test_reference_strategy_not_registered.py``
enforces the non-registration invariant so future maintainers cannot
accidentally promote the illustration into a live process.
