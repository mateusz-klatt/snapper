# Order execution support

Snapper distinguishes catalog discovery, implemented execution, account eligibility
and live activation. A venue client method or a visible price does not establish
all four. The execution kill switch, scoped wallet credentials, exact instrument
identity, product capabilities and trading caps remain required.

## Product boundaries

| Product | Catalog and sizing | Creation boundary |
| --- | --- | --- |
| Kraken ordinary spot | Existing base-asset sizing | Existing authorization and risk checks |
| Kraken tokenized assets / xStocks | Separate quote markets, catalog-derived asset class, direct precision and status evidence | Refused until immutable quantity units and corporate-action accounting are integrated |
| Kraken Futures | Signed quantity precision, explicit payoff and currency evidence, native order units | Refused until derivative cash, margin and engine accounting are integrated |
| Kraken equities / FCM feed | Market data and contract discovery | No implemented order client |
| Paper | Cash-only spot simulation | Manual REST/MCP require an authoritative supported source profile; no derivative demo |

The application refuses tokenized creation with
`tokenized_unit_accounting_unavailable` and derivative creation with
`derivative_accounting_unavailable`, even if an old cached capability says
`can_trade=true`. A catalog denial may be returned earlier as
`instrument_market_data_only`. The executor repeats the accounting check for
its actual execution venue before acquiring an order client. These creation
checks do not block cancellation.
Kraken creation also requires a positive catalog product classification. A cold,
mixed or unknown classification returns `execution_product_identity_unavailable`,
including when an independently retained CCXT alias could still resolve.

Manual paper admission verifies the original source venue and exact instrument
UUID. Directly selected paper instruments follow their current stored source mapping.
Missing, unmapped or unsupported source profiles return
`paper_source_identity_unavailable`; known contract and token profiles retain
their accounting refusals. Positively classified Kraken currency products may
use ordinary spot paper without an optional specification. Polygon and
Walutomat require an explicit compatible source `spot` or `etf` profile. Legacy
Polygon equity labels alone are insufficient, so unattested equity paper remains
unavailable until that source profile is established.

The Polygon updater derives cash profiles from active `stocks` references with
explicit `CS` or `ETF` type, matching ticker and quote currency, and the
[provider accuracy timestamp](https://massive.com/docs/rest/stocks/tickers/all-tickers).
It revokes an earlier profile when the current reference becomes unsupported,
inactive, contradictory or incomplete. Cache reads preserve the provider time;
older caches lacking it remain unattested until an ordinary reference refresh.

Kraken's [current xStocks availability rules](https://support.kraken.com/articles/xstocks-availability)
separate EEA buy/sell/convert access from Pro/API order-book access. Account
eligibility requires independent venue evidence.

## Order of waiting commands

A live executor handles one order command after another. A stop can queue many
cancels, and each can take seconds while the venue answers slowly. An exit that
waits longer than the dispatch limit is refused, so it doesn't wait behind cancels
that it doesn't need:

- An exit goes before waiting cancels in other assets. An exit is an order whose
    terms only allow a reduction: a reduce-only order, or an unlevered sale where
    the venue has no such flag. Selling the EUR settlement balance on Kraken Spot
    isn't an exit.
- Waiting cancels on any pair with the exit's base asset go first. Such an order
    can hold the quantity that the exit sells, or it can match the exit.
- An exit never goes before another submit or a change of an order's price. Exits
    keep their order, and so do the cancels of one pair.
- After four commands in a row that went before an older one, the oldest one goes. So
    a series of exits can't hold up a cancel for good.

The executor reads at most 100 commands ahead. Later ones wait in its socket, and it
doesn't see an exit among them until enough commands before it are done. It finishes
the command that it is working on and sends none twice. While it runs, it never drops
a waiting cancel, however long that waits.

## Kraken Spot cancel outcomes

For a dispatched Kraken Spot cancel command, the executor publishes an unknown
outcome when the reply is missing or unusable, or when the subsequent order
lookup fails. The executor leaves the command dispatched for reconciliation.
A confirmed Kraken refusal, including a rate limit, invalid nonce or temporary
lockout, follows the normal refusal path. The executor then looks the order up. If
the target still works, or if the lookup fails, the attempt counts as failed, and the
STOP sweep can retry it. The same applies to a cancel that the client didn't send
because its circuit breaker is open.

The cancel request and the lookup after it have a five-second socket timeout each,
on CCXT and on the native API. The lookup follows the cancel without a pause and is
never repeated. The executor waits eight seconds for it at most, because an exit can
wait behind it.

- **The lookup can have no turn in that time**, when Kraken's call counter is full or
    other requests are under way. It is then never sent, and the outcome of the cancel
    is unknown until the reconciliation.
- **A lookup that is under way keeps the connection** until its socket timeouts end. So
    the next order can reach Kraken up to 13 seconds after the lookup began, and later
    if other requests wait in front of it. Queueing adds to the time of the cancel too.

## Walutomat request validation

Walutomat limit orders require an explicit positive finite price. The adapter
refuses omitted, zero, negative and nonfinite prices locally before authentication,
request signing or HTTP, so the order remains definitively unsubmitted. Market and
stop orders are also refused locally.

For a dispatched order, the [Walutomat v2 specification](https://api.walutomat.pl/v2.0.0/v2_0_0.yaml)
requires HTTP 200 with a valid `success` field. Snapper treats other HTTP
statuses, malformed envelopes and unconfirmed refusals as an unknown submit
outcome. It retains the original `submitId` for lookup. A complete HTTP 200
reply with a usable order ID confirms acceptance. A structured HTTP 200
reply with a documented definitive refusal confirms rejection.

## Quantity and monetary evidence

The Futures [instrument catalog](https://docs.kraken.com/api-reference/instrument-details/get-instruments)
defines quantity precision independently of `contractSize`. For signed precision
`p`, the increment is `10^-p`: precision `4` means `0.0001`, while `-3` means
`1000`. Missing or unusable precision does not fall back to the multiplier.

The catalog's `tradeable` flag describes a product that is or has ever been a
market. It does not establish current availability. Snapper derives current
status from the separate expiry, suspension and post-only flags: explicit
expiry or suspension is inactive; missing status evidence is unknown; and a
post-only restriction remains distinct from unrestricted activity. The source
flags are bound into the specification version. Current Futures submission
requires the corrected `s2a-v4` interpretation and an active market; unknown,
inactive and post-only states are refused by the current admission path.
Account-specific eligibility and dispatch freshness require separate evidence.

Economic unit certification survives a market becoming inactive. The supported
`s2a-v3` and `s2a-v4` quantity interpretations remain compatible for reconciliation
under the existing freshness rules. Historical unit snapshots retain their
original revisions and canonical bytes; they do not authorize another order.

Published Futures categories distinguish equity, commodity, Forex and index
exposure from crypto markets. Category corrections preserve market UUIDs and
aliases. An equity-related perpetual remains a derivative; the classification
does not establish share ownership or execution eligibility.

`native_order_quantity_unit` records the venue's order-entry dimension.
Verified unit-sized `flexible_futures` use `base_asset`; supported legacy
contract definitions use `contract_count`. Existing internal position quantities
retain their compatibility representation. The two labels are disclosed
separately; they are not interchangeable for an arbitrary contract.

Specifications also retain an optional atomic monetary tuple:
`contract_payoff_model`, `contract_value_currency` and `settlement_currency`.
Linear multipliers are denominated in base units; inverse multipliers are
denominated in quote currency. Settlement currency describes economic P&L before
an account's payout conversion preferences. Unknown historical values remain
null. Migration 0055 refuses a downgrade that would delete recorded evidence.
It acquires a database write fence before checking for evidence and keeps the
check and schema change in the caller's transaction. PostgreSQL requires
`READ COMMITTED`; an unsupported transaction configuration is refused.

An internal immutable snapshot store binds quantity and monetary interpretation
to an exact instrument/specification revision and a durable submission or fill.
It checks account and venue scope, historical request material, original raw
numeric evidence and its stored numeric mirrors. Database guards reject snapshot
updates and deletion; a populated snapshot table also prevents a lossy downgrade.
Submission and Futures fill producers bind actual route, original command,
source receipt and financial-row identities to this store. Fill evidence
separates provider execution time from local recording time. Original admission
units remain authoritative when a later catalog refresh changes current
metadata. Active executor dispatch, accounting consumers and financial-state
holds still require integration before tokenized or derivative creation.

The USD cap oracle uses full exposure, independently of leverage or collateral:

- Linear contracts: `abs(quantity) × multiplier × price`.
- Inverse contracts: `abs(quantity) × multiplier` in quote currency.
- Spot: `quantity × price`.

Derivative valuation requires current direct-source provenance, fresh unit
certification, explicit compatible currencies and known unexpired maturity for
dated contracts. A cached price cannot extend certification or preserve a
revoked specification. Missing derivative semantics never use spot arithmetic.
Legacy spot valuation is limited to known spot sources; unknown venues or
unrecognized quantity and product dimensions are refused.
The live candle pipeline is the production price source. For the main
instrument and each FX plane, the newest active 1m candle supplies the price.
This includes `calculated`, `native`, `synthesized`, and provisional rows.
Freshness uses `open_at + 60s`, capped at `now` for the current minute, and
uses `open_at` for future-opened candles. The oracle requires a positive finite
price. Instruments without a usable live candle are refused. The
`market_snapshots` table is reserved for research.

Non-USD quote exposure uses current market-data-enabled, non-paper forex
planes against USD. The oracle normalizes direct and inverse rates from the
latest active 1m candle per instrument. At the newest usable timestamp, it
discards each plane (base, quote, exchange) with disagreeing rates. The
remaining planes follow the position-display venue order. Walutomat comes
first for PLN in either orientation, with other venues in lexical order.
Other pairs use lexical venue order. Within a venue, a direct currency-to-USD
plane comes first, followed by instrument public ID and candle public ID.
USD quotes need no FX lookup. The oracle excludes
historical and carried P&L conversion rates. General commodity, option, margin
and collateral valuation remain outside this profile.

Both marks must be at most 300 seconds old and at most 5 seconds ahead of the
final clock, with inclusive boundaries and timezone-aware timestamps. The main
price and its evidence timestamp have a 60-second cache. The converter rereads
metadata and every FX leg on each conversion. Freshness,
certification and contract expiry are checked again after all awaited reads,
including cached and USD-only calls. Missing or unsafe evidence reports
`caps_price_unavailable`, retaining structured reason codes (`snapshot_missing`
for a missing instrument candle, `price_stale`, `fx_snapshot_missing` for a
missing USD FX candle, `fx_price_stale`, etc.). The reason `fx_plane_conflict`
applies when every FX plane at the newest usable timestamp has disagreeing
normalized rates.

Admission stores the converted value in `submitted_notional_usd`, rounded up to
whole cents by the existing cap enforcer. The rolling 24-hour cap uses that
stored USD value; current FX rates never revalue old submissions.

Paper ticker lookups and unpriced simulator fills require a valid 1m close
with evidence no more than 300 seconds old. Manual paper MARKET admission
requires a close and a persistence timestamp within 120 seconds and returns
`no_reference_price` when either is unavailable. Position payloads keep an
aged close and its unrealized PnL for display, with `mark_stale` and
`mark_as_of` identifying the evidence.

Legacy live submissions without a stored USD value permit `quantity × price`
only when catalog versions at submission prove a USD quote on a known spot venue
without derivative quantity, product, multiplier, monetary-field or provenance evidence. Ambiguous or contract
units refuse rather than reconstructing historical payoff.
An unknown, conflicting or non-USD quote, or a missing price, refuses a capped
new submission with `prior_notional_unpriced`. Native symbol spelling and today's
FX rate cannot supply historical currency evidence. Cancel commands are excluded
from the rolling sum; an admitted create later cancelled still counts within its
original 24-hour window.

A pure contract position fold uses arithmetic entry averaging for linear
contracts and harmonic entry averaging for inverse contracts. It retains an
unchanged payoff specification and realizes settlement P&L on the closed portion
of a fill, including partial closes and flips. It transfers no cash and assigns
no fee currency. This component is not yet connected to engine projections,
margin, funding or portfolio valuation; derivative creation remains refused.

Kraken [Multi-M definitions](https://support.kraken.com/articles/4844429542676-trading-multi-collateral-derivatives)
use base quantities. A separate pure Decimal valuation component provides linear
and inverse notional and settlement P&L formulas. Its presence does not enable
the spot-oriented execution engine to account for derivatives.

## Order entry and discovery

REST manual orders accept only the implemented `GTC` input policy. Other
time-in-force values are rejected rather than silently stored without execution.
This input vocabulary does not override the venue's own market-order behavior.
Maker-only and reduce-only instructions remain subject to the shared venue and
order-type rules.

Durable command status changes preserve maker-only instructions so recovery
reconstructs the original request. At the Futures client boundary, take-profit
requires its trigger price and retains an independently optional limit leg.
Native trailing creation is refused until the request contract carries the
required deviation value and unit. Existing trailing orders remain readable
and cancellable. Manual REST/MCP entry retains its four supported order types.

MCP clients can call `list_instruments` and then
`get_order_instrument(exchange, instrument)` to obtain the exact instrument UUID,
native quantity unit, increment, multiplier, expiry, source, certification and
unambiguous catalog order constraints. The read also discloses cached tradability
and the actual venue's product accounting refusal. It requires `READ_MARKET_DATA`
and does not check account permissions, balances or live activation. The separate
paper source-profile proof runs at manual admission; the catalog read alone does
not certify it. Manual writes retain their own identity, authorization,
capability and risk checks.

The web ticket retains an idempotency key for the same effective order after a
lost response and rotates it when the payload changes. Request generations keep
an earlier completion from changing a reopened ticket. Confirmation amounts use
the selected quote currency. Supported maker-only and reduce-only controls are
shown according to the selected execution route.

## Kraken Spot margin closes below the order minimum

A partial fill can leave a margin position smaller than Kraken's minimum
order size. A market close that meets the base minimum uses the requested
quantity even when a cached candle estimates a quote notional below Kraken's
minimum. If Kraken returns `Order minimum not met`, Snapper records a durable
incident and alerts the wallet owner and live-halt resetters.

The residual close path requires an adapter that can read individual Kraken
margin positions and submit a zero-volume close. That adapter integration is
pending. The reservation pins the account, opening order, and strategy. At
dispatch, a change in the reserved close mode, a change in that identity, or
a working order on the pair blocks the residual close. The notification
sidecar retries unconfirmed alert writes on later scans of recent incidents.

## Live Kraken loss checks

The wallet checks the account's loss both when reserving an order and when
claiming its send. A spot buy reserved before a breach can still be refused before
it reaches Kraken. The reservation, the send claim and the automatic stop share
the live halt transaction lock, and both checks read the loss only while they
hold it. A loss block defers an exit as a retryable unproven reduction when
the held quantity covers it but another order still claims part of it, as the
latch does. It never refuses that exit for good. The executor reads the account outside the wallet fence
and verifies the loaded credential under that lock before storing a sample.
When an invalid sample shows a possible breach, even on both readings,
or an incoming payment cannot be valued, new exposure and reset freeze
at once. Cancels and proven reductions remain available. After two minutes
without a valid sample from the first such event, the trader latches and
alerts the owner, even on a flat account.

An unpriced credit cannot clear a loss. The executor deducts all priced
credits and applies the usual reading checks to prove a breach. Disputed
fresh valuations must both support the breach. If local marks are known
to be stale, only Kraken counts. Two breaches within 60 seconds still
latch immediately.

| Refusal | Evidence required before adding exposure |
| --- | --- |
| `live_loss_anchor_missing` | A seal for this wallet and this account |
| `live_loss_sample_stale` | A valid sample less than two minutes old and a measurable loss |
| `live_loss_funding_unconfirmed` | Admin confirmation of all pending funding |
| `live_loss_limit_reached` | Loss below the limit and no breach in the last 60 seconds |
| `live_loss_state_unavailable` | Readable loss records |

The loss checks allow cancels and proven reductions, including a reduce-only
buy that covers an existing short. The entire buy must fit the remaining
short after fees and other commitments, both at reservation and at the send
claim. An exit above a size cap also requires the separate
[cap exemption](operations.md#live-caps-and-closing-orders), which defaults
to off. A possible reduction without sufficient evidence can return
`live_halt_reduction_unproven`.

Independent mode, venue and position checks still apply. A latch
also initiates cancellation of working orders, including protective orders.
See [operator recovery](operations.md#automatic-live-loss-halt).

## Fee currency on Kraken spot sells

Kraken charges a spot sell in the sold asset by default, so selling a whole
position leaves nothing to pay the fee with. With leverage, Kraken would take
the fee from coins that don't belong to the position, and the position's P&L
would stay incomplete. Snapper therefore requests a quote-currency fee (`fciq`)
on every spot sell, with or without leverage, whether it comes from the trading
engine, a plan or the owner. Kraken can override this preference.

For every spot order, including manual, plan and one-shot orders, Snapper books
a streamed quote fee in the quote currency. It uses the USD equivalent when
Kraken charges the traded coin or splits the fee across assets. After a
publish failure, restart or adoption, the executor retries recorded fills
in order before publishing a later stream fill or correcting a gap. Each
retry keeps the recorded execution ID, fee amount and fee currency, even
when a cumulative fee adjustment is tiny or zero. If a later trade has no
execution ID and an earlier fill still cannot publish, the executor leaves
the gap for reconciliation. It needs an ID to retry the trade in order.

**Known limitation for missing trades.** Both the CCXT and native Kraken
spot snapshot parsers infer the cumulative commission's currency from
`oflags`. They use the quote currency for `fciq` and the base currency for
`fcib`. With neither flag, the currency is unknown and a gap correction
books no fee.

If every trade was missed and Kraken overrode the preference or split the
fee, a correction can book the commission in the wrong currency.

A correction can also count a fee twice. This happens when an earlier streamed
fill of the order was booked in USD and the correction uses another currency.
A fill is booked in USD when Kraken charges the traded coin (`fcib`, or an
overridden `fciq`), splits the fee, or sends no list of fees. Fills stored by
an older version can be in USD too. Check Kraken's trades and ledger entries
for the amounts charged in each currency.

## Durable request consistency

The outbox and the final executor creation boundary verify that a durable
command's historical request material stayed unchanged. Status revisions may
change lifecycle fields; they cannot change quantities, prices, modifiers,
ownership or other request material. A historical conflict records a durable
local dispatch barrier for that command. Missing or unavailable proof holds
creation without inventing a venue rejection. An outbox proof-storage failure
propagates to its supervisor rather than repeatedly revising retry status.

Executors also require the queued request to match the proven command and the
actual wallet, venue and execution mode. Paper execution requires Paper mode;
a live venue cannot accept a frame merely labelled as Paper. Existing venue
orders can still be adopted and cancelled.

This barrier applies to one logical command. It does not reserve cash or
exposure, freeze an engine or prevent a new command after the engine's existing
60-second in-flight timeout. Durable scope holds, recovery of those holds and
explicit resolution remain separate work.

## Native inventory observations

Kraken Futures startup captures account-wide open orders and open positions
through the actual authenticated SDK transport. It reuses the successful
key/accounts preparation before handing its original runtime token to the
private socket. Each endpoint commits its own immutable attempt before its GET
and retains the original privacy-checked response with its outcome. READ_ONLY
keys can supply these observations; no margin profile or trading permission is
inferred from them.

Orders and positions have independent ordering across credential rotation. The
newest pending or failed attempt masks an older success. Current reads verify
the actual key proof, owner root, selected credential and original clock chain
under the wallet fence. The observation window is 30 seconds from the original
key GET start, with at most five seconds of provider clock skew. Delayed
completion cannot renew the window. A later refresh explicitly prepares and
closes its own source token; cancellation waits for started transport work.

Futures startup recovery and periodic reconciliation use this qualified order
inventory. Durable orders without their original selected submission context
remain parked, whether observed present, absent or unavailable. Inventory alone
does not authorize adoption, a terminal status, corrective fills or reconstructed
admission. Those paths do not fall back to unretained SDK order lookups.

The account observer uses the retained position response and original
observation time. A genuinely observed empty array remains distinct from
unavailability. The existing display requires a real mark price and funding
operand; a source that cannot supply them produces an explicit component error
instead of invented values. Source quantities retain their exact decimal
interpretation before final display conversion.

Migration 0066 adds the attempt/outcome tables and their SQLite/PostgreSQL
immutability guards. Existing migrations through 0065 remain unchanged.
Apply the migration before starting the new executor. A populated inventory
history prevents a destructive downgrade, including when only a pending attempt
exists. A host clock regression refuses new attempts until the clock catches up.
Separate accounts, orders and positions responses are not an atomic funds
snapshot. Product creation remains subject to the accounting refusals above.

## Remaining accounting work

An internal Futures recording transaction now joins one actual execution,
source event, immutable unit witness, source-seeded position and durable
publication intent under the wallet write fence. Position quantities and
modeled settlement P&L remain separate from native cash entries. Cash changes
come from the venue's retained account-log balance changes; trade notional and
modeled realized P&L do not become cash transfers.

Recording notifications use
`accounting.contract_position.<exchange>.<environment>.<wallet>.<instrument>`
and carry references to the committed facts. A retry retains the same message
identity. A delivery receipt means the local publisher returned successfully;
it does not prove broker persistence or consumer acknowledgement. Consumers
must recover the durable ledger and deduplicate independently. These internal
writers are not yet connected to the active executor and engine lifecycle.

The Futures executor accepts an optional `environment` in its encrypted
credential envelope. Exact values are `production` and `demo`; absence retains
the legacy production selection. Blank, non-string or other values are refused
before client construction. Public endpoint evidence must agree with the
selected environment. This route is distinct from Paper simulation. Demo
financial eligibility additionally requires catalog evidence from the actual
demo source and account-specific reconciliation; the routing option alone does
not establish either.

Native account evidence must preserve each margin profile and its original
source clock. Flattened balances across profiles and collateral valuations
cannot establish one account's native cash. Captured stream continuity also
does not prove that all earlier fills were recorded or that collateral is
available for a new order. Those boundaries remain part of the integration.

The source-profile proof currently applies at manual REST/MCP admission. The
final Paper executor and recovery path do not yet repeat that asynchronous proof
from a source instrument UUID. Their synchronous actual-venue check does not
certify preexisting queued or strategy-origin paper commands. This remaining
boundary must be integrated independently; the cash simulator is not a
contract-aware derivatives demo.

Paper instruments retain their identity when their source mapping changes.
Position and projection-checkpoint identities currently omit that source.
Consequently, proof for a newly admitted command cannot establish the source
of retained cash, positions or P&L. Enabling a new source profile requires an
immutable original-source attestation and a compatible financial-state anchor,
or an explicit migration/quarantine policy for older state.

xStocks quantities may be raw SPV tokens or rebased underlying-equity units.
Kraken's [execution stream](https://docs.kraken.com/exchange/api-reference/spot-websocket-v2/executions)
defaults to rebased quantities, while the
[open-order query](https://docs.kraken.com/api-reference/account-data/get-open-orders)
offers a unit convention selector. Immutable order and fill evidence must retain
the reported convention and the applicable corporate-action multiplier before
these products can enter accounting. A later multiplier must not reinterpret an
earlier fill. Corporate actions require their own adjustment events.

Derivative enablement additionally needs position accounting independent of spot
cash transfers, settlement-currency realized P&L, fees, funding, collateral and
margin reconciliation, expiry settlement, account-specific accessible instruments
and demo recovery evidence. The existing FCM market-data feed is separate from
Kraken's US Perps API and does not establish a CME order route.
Listed futures additionally need daily settlement and variation cash flows
while positions remain open, product-specific settlement rounding and delivery
or closeout calendars. Closed-position P&L and perpetual funding alone do not
provide that accounting.
