# AI Integration

Snapper exposes a **Model Context Protocol (MCP)** endpoint at
`/api/mcp` so Claude Desktop, Cursor, Windsurf, or a plain `curl` client
can authenticate with a long-lived AI delegate or researcher access JWT
and call a permission-filtered set of trading and market-data tools. The surface is
vendor-neutral — no Anthropic or OpenAI SDK is bundled in Snapper
core. Browser-hosted web assistants (such as Claude.ai and ChatGPT) can
also connect over HTTPS using OAuth 2.1 — see
[Web AI connectors (OAuth)](#web-ai-connectors-oauth).

This doc covers:

1. [Feature flag](#feature-flag)
2. [Creating an AI delegate](#creating-an-ai-delegate)
3. [Creating an AI researcher](#creating-an-ai-researcher)
4. [Token model](#token-model)
5. [Client configuration examples](#client-configuration-examples)
6. [Available tools](#available-tools)
7. [Safety caps](#safety-caps)
8. [Kill switch + deactivation](#kill-switch--deactivation)
9. [Rate limits](#rate-limits)
10. [Error catalog](#error-catalog)
11. [Security model](#security-model)
12. [Web AI connectors (OAuth)](#web-ai-connectors-oauth)

---

## Feature flag

The `/api/mcp` sub-app is always mounted and gated by the
`ai_integration_enabled` database setting.

1. The flag **defaults to `true`** — a fresh install exposes the MCP
    endpoint and the AI Integration navigation entry with no manual
    setup. A caller with `configure:system` can disable the feature through
    the Settings UI or directly:

    ```bash
    curl -X POST http://localhost:8000/api/settings/ai_integration_enabled/set \
      -H "Authorization: Bearer <settings-manager-jwt>" \
      -H "Content-Type: application/json" \
      -d '{"session_id":"cli","sequence_id":1,"public_id":"'$(uuidgen)'","timestamp":"2026-04-20T00:00:00Z","payload":{"value":"false","category":"system"}}'
    ```

    The change applies at once in the API process that served the write and
    within five seconds in any other, without a restart. A stored value
    enables the feature only when it is exactly `true`.

2. The feature endpoint itself is public, but the frontend route and
    navigation entry require `read:ai_integration`. The page derives all
    management controls separately from `manage:ai_integration`, so the
    current `viewer` set can inspect its operator-scoped integration state
    and the `auditor` set can inspect integration state globally, without
    gaining a mutation. After authentication, the page reads
    `GET /api/settings/features` and renders the enabled or disabled state.
    The MCP endpoint, `/api/ai-delegates/*`, and `/api/ai-researchers/*`
    return `503 feature_disabled` when the stored value is anything but
    `true`. They also do so when the setting cannot be read within two
    seconds, and while the API server is still starting. With no stored
    value the feature is on.

3. When the flag is on, the MCP endpoint requires every request to
    carry a valid `Authorization: Bearer <jwt>` header; anonymous
    requests receive `401 missing_bearer_token`. When the flag is off,
    all requests — anonymous or authenticated — short-circuit to
    `503 feature_disabled` before any token verification runs.

Authorization uses each token's effective grant from Snapper's 43-permission
catalogue, not a role hierarchy. Roles are named permission sets. The current
`viewer` set includes `read:ai_integration` and `read:ai_reviews`, uses its
operator memberships for read-only integration visibility, and contains no
AI-integration management permission. A token with `manage:ai_integration`
receives the creator-owned delegate view. Read-only tokens with effective
`read:all_scopes` or `impersonate:operator` receive the global delegate view,
including active delegates without operator memberships. The current `auditor`
set has both read permissions and `read:all_scopes`, with no management
permission. Global read scope also applies to the AI-review audit list.

---

## Creating an AI delegate

An **AI delegate** is a dedicated user assigned the `ai_delegate` named
permission set and minted per MCP client by a caller with
`manage:ai_integration`. Delegates:

- Cannot log in via the web UI password form (the placeholder password
    hash is opaque to humans).
- Cannot see other delegates, operators, or wallets — their wallet scope
    comes from the operator they are bound to.
- Carry per-delegate safety caps independent of the operating
    operator's caps.

Each integration owner may own at most 5 active delegates (deactivated
delegates do not count toward the cap, so rotation is unbounded).

Create one via `POST /api/ai-delegates`:

```bash
curl -X POST http://localhost:8000/api/ai-delegates \
  -H "Authorization: Bearer <integration-manager-jwt>" \
  -H "Content-Type: application/json" \
  -H "X-CSRF-Token: <csrf>" \
  -d '{
    "session_id": "cli",
    "sequence_id": 1,
    "public_id": "'$(uuidgen)'",
    "timestamp": "2026-04-20T00:00:00Z",
    "payload": {
      "label": "Claude Desktop",
      "operator_public_id": "<operator-public-id>",
      "permissions": [
        "read:market_data",
        "read:orders",
        "read:positions",
        "read:strategies",
        "read:signals",
        "read:system_status",
        "read:backtests"
      ],
      "caps": {
        "max_open_orders": 3,
        "max_daily_notional_usd": 1000.0,
        "max_cancels_per_minute": 10
      }
    }
  }'
```

`payload.operator_public_id` is optional. When omitted, Snapper binds the
delegate to the caller's `primary_operator_public_id`; if the caller has
no primary operator, create returns 422 until an explicit operator is
supplied. When the caller's effective grant lacks `impersonate:operator`, a
supplied operator must be in the caller's authenticated operator claims. An
effective grant containing `impersonate:operator` may bind explicitly to any
operator. The minted delegate token inherits scope from that bound operator,
so later scope grant changes for that operator control which wallets and
instruments the delegate can act on.

`payload.permissions` independently downscopes what that credential may do.
The read-only monitoring example above omits order creation, cancellation, and
position management even though the `ai_delegate` named set contains them.
The server enforces the intersection of the named set and token grants and
returns 422 if the request includes a permission outside that set. Omit
`permissions` to retain the complete named-set grant.

The response is **one-shot**. Copy the token out of the HTTP session
immediately — Snapper never re-serves it:

```json
{
  "type": "delegate_created_response",
  "sequence_id": 1,
  "public_id": "<envelope-uuid7>",
  "timestamp": "2026-04-20T00:00:00Z",
  "session_id": "<server-session>",
  "topic": null,
  "payload": {
    "delegate": {
      "public_id": "019da9e...",
      "username": "ai-claudedesktop-a1b2c3",
      "label": "claudedesktop",
      "created_by_user_public_id": "<creator-user-id>",
      "created_at": "2026-04-20T00:00:00Z",
      "is_active": true,
      "caps": { "max_open_orders": 3, "max_daily_notional_usd": 1000.0, "max_cancels_per_minute": 10 }
    },
    "access_token": "<jwt-with-90d-exp>",
    "expires_in": 7776000
  }
}
```

Other endpoints on `/api/ai-delegates`:

- `GET /api/ai-delegates` — requires `read:ai_integration`; a management
    token sees creator-owned delegates. A read-only token with effective
    `read:all_scopes` or `impersonate:operator` sees all active delegates,
    including those without operator memberships. Other read-only tokens see
    delegates bound to their operator memberships. Tokens are never re-served.
- `GET /api/ai-delegates/{id}` — requires `read:ai_integration` and applies
    the same creator-owned, global read-only, or membership-scoped view.
- `PATCH /api/ai-delegates/{id}` — update caps (SCD2 close+insert).
    Requires `manage:ai_integration`; `label` and `username` are immutable
    post-mint.
- `POST /api/ai-delegates/{id}/deactivate` — kill switch. Publishes
    `admin.user_deactivated` on the bus for immediate fanout. Requires
    `manage:ai_integration`; every Snapper instance also polls the DB-backed
    deactivation registry so matching WebSocket sessions close and token LRU
    entries are evicted even if the broker is unavailable.

---

## Creating an AI researcher

An **AI researcher** is a dedicated principal assigned the `ai_researcher`
named permission set for contexts that ingest hostile third-party material.
That set is exactly:

- `read:market_data`
- `read:market_views`
- `submit:market_view`
- `manage:self_account`
- `read:scope_grants`

It does not receive signal, order, position, or system-status permissions.
Consequently it cannot subscribe to `ai_reviews.` or call the order-,
position-, signal-, and review-shaped MCP tools. It can subscribe to the
`ai_research.` wake root when its token retains `submit:market_view`. Periodic
wakes arrive on `ai_research.{round_public_id}.request` with an
`ai_research.request` frame carrying `round_public_id` and `trigger`; the round
is durable even when the auxiliary wake is lost. The default
`snapper-mcp watch` topic set includes this research root.

Open **AI Integration → Create researcher** and enter a label, or send
`POST /api/ai-researchers` with a
`ResearcherCreateRequest` envelope:

```json
{
  "type": "researcher_create_request",
  "sequence_id": 1,
  "public_id": "<client-uuid7>",
  "timestamp": "2026-07-21T00:00:00Z",
  "session_id": "cli",
  "payload": {
    "label": "Macro Research",
    "permissions": ["read:market_data", "submit:market_view"]
  }
}
```

The response returns the researcher projection and its long-lived access token
once. Copy the MCP configuration before closing the dialog. The researcher
table shows your active count, limit, and token expiry. Open a researcher’s
details to revoke its credentials and close its sessions.

Settings control the limits independently. `max_ai_researchers_per_owner`
defaults to 5 and `max_ai_delegates_per_owner` defaults to 10. Both accept
integers from 1 to 50 and apply on the next creation attempt. If a setting
row is absent, its default cap applies. Provisioning persists only `users`
and `user_active_tokens` rows: no `user_trading_caps`, operator membership,
or `ai_delegates` row is created, so researchers never enter consult
admission accounting.

---

## Token model

Each AI delegate or researcher mints a single long-lived (~3-month) access JWT.
The same token authenticates both the proxy MCP server and the
optional push-wakeup watch monitor. Delegate revocation is server-side:
`POST /api/ai-delegates/{id}/deactivate` flips
`users.is_active=False`, revokes the delegate's `user_active_tokens`
row, publishes `admin.user_deactivated` on the bus, and each
Snapper instance evicts matching verify-cache entries on receipt
or through the DB-backed fallback scanner. The local JTI blacklist
uses a 10-second grace window for requests that raced the kill
switch. The 90-day `exp` is a ceiling, not a commitment; integration owners
are expected to rotate delegate tokens on the cadence that fits
their key-management hygiene.

Use `GET /api/ai-researchers` to list active researchers and
`GET /api/ai-researchers/{id}` to read one. Both routes require
`read:ai_integration` and return researcher details and token expiry.
The access token itself is available only in the creation response.

To revoke a researcher you created, use **Revoke** in its AI Integration
detail view or call `POST /api/ai-researchers/{id}/deactivate` with
`manage:ai_integration`. The shared user-deactivation flow marks the
researcher inactive, revokes its access tokens, and publishes
`admin.user_deactivated` to close active sessions. A deactivated researcher
drops out of the active list and frees a slot for its owner.

---

## Client configuration examples

### Multi-CLI setup (`snapper-mcp integrate` and `snapper-mcp doctor`)

`@mateusz-klatt/snapper-mcp` (`>= 0.16.0`) ships a unified installer and
verifier that wires MCP tool access and interactive-only session wake across
Claude Code, Codex, GitHub Copilot CLI, Antigravity, Kimi Code, Grok CLI, and
Cursor CLI. Credentials stay in an owner-only mode-`0600` `config.json` file in
the `snapper-mcp` state directory (or an existing `--config PATH`) so raw
bearer tokens are never written into generated client configs, hook commands,
or wake-worker `argv`. `integrate` requires a durable `snapper-mcp` binary path
(global install or `--bin PATH`) and refuses ephemeral `npx` cache paths:

```bash
npm install -g @mateusz-klatt/snapper-mcp@0.16.0

# Read the delegate JWT silently (keeps the token out of ps argv and shell history)
printf 'Snapper delegate JWT: ' && read -rs SNAPPER_ACCESS_TOKEN && printf '\n'
SNAPPER_ACCESS_TOKEN="$SNAPPER_ACCESS_TOKEN" \
  snapper-mcp integrate all --base-url https://snapper.example.com/api/mcp
unset SNAPPER_ACCESS_TOKEN

# Or point directly at an existing owner-only (0600) JSON credential file
snapper-mcp integrate codex --no-wake --config ~/.config/snapper/pat.json

# Verify client configs, wake hooks/watchers, and token shape/expiry offline
snapper-mcp doctor

# Cleanly unwire Snapper-managed entries and restore prior client files
snapper-mcp integrate all --remove
```

### Claude Code plugin (marketplace install)

In any Claude Code session:

```text
/plugin marketplace add mateusz-klatt/snapper-mcp
/plugin install snapper-mcp@mateusz-klatt-snapper-mcp
/reload-plugins
```

Claude Code prompts for two required values at install time (per the
plugin's `userConfig` schema in
`integrations/snapper-mcp/.claude-plugin/plugin.json`):

- **Snapper API URL** -- your backend's `/api/mcp` endpoint. The
  `@mateusz-klatt/snapper-mcp` bridge accepts the value with or without
  a trailing slash and normalizes it before connecting.
- **Access token** -- the `access_token` from the `delegate_created`
  response (or paste from the AI Integration page's config-snippet
  generator). Delegates are PAT-style: the JWT lifetime is
  ~3 months (`LONG_LIVED_TOKEN_EXPIRE_DAYS = 90`); operators are
  expected to rotate by minting a fresh delegate via the same flow
  before the existing one expires. Revocation is immediate:
  deactivating the delegate in Snapper invalidates the associated
  `user_active_tokens` row server-side within one bus round-trip.

Run `/mcp list` to confirm the `snapper` server is connected. The
plugin pins the runtime to a specific `@mateusz-klatt/snapper-mcp`
version — the manifest hardcodes the exact version string in
`mcpServers.snapper.args` (currently `@0.16.0`), kept in lockstep
with the plugin's own `version` field by the
`integrations/snapper-mcp/test/plugin_manifest.test.ts` parity
test so a bump to either side fails CI until both match. Future
runtime publishes do not silently upgrade existing installs;
`/plugin update snapper-mcp` opts in. The manifest marks the access token
as `sensitive: true`; the host controls storage of its user configuration.
In plugin context, the bridge attempts to seed a separate `env.json` under
`CLAUDE_PLUGIN_DATA`, containing the API URL and token for the watch monitor.
It writes and chmods the temporary file to mode `0600` before atomically
renaming it; a seeding failure is logged. Do not print this credential file.

### Claude Desktop

Add to `~/Library/Application Support/Claude/claude_desktop_config.json`:

```json
{
  "mcpServers": {
    "snapper": {
      "command": "npx",
      "args": ["-y", "@mateusz-klatt/snapper-mcp"],
      "env": {
        "SNAPPER_BASE_URL": "https://snapper.example.com/api/mcp",
        "SNAPPER_ACCESS_TOKEN": "<copied-from-create-response>"
      }
    }
  }
}
```

The `@mateusz-klatt/snapper-mcp` npm wrapper presents the access
token as a Bearer header on every request. On 401 the bridge
surfaces the auth failure to the MCP host once per session;
recovery is via recreating the AI delegate in Snapper.

### Cursor

In `~/.cursor/config.json`:

```json
{
  "mcpServers": {
    "snapper": {
      "url": "https://snapper.example.com/api/mcp/",
      "headers": {
        "Authorization": "Bearer <access-token>"
      }
    }
  }
}
```

The delegate access token Cursor sends as a Bearer header is a
long-lived PAT JWT (~3 months), so day-to-day operation does not
require token rotation more often than the 90-day expiry. Revocation
is by deactivating the delegate
in Snapper (which invalidates the underlying `user_active_tokens`
row); recovery is to recreate the delegate and update Cursor's
`Authorization` header with the new token.

### Windsurf

`~/.codeium/windsurf/mcp_config.json`:

```json
{
  "mcpServers": {
    "snapper": {
      "serverUrl": "https://snapper.example.com/api/mcp/",
      "auth": { "type": "bearer", "token": "<access-token>" }
    }
  }
}
```

### curl (diagnostics)

Quick reachability check:

```bash
# Feature flag
curl http://localhost:8000/api/settings/features

# Hello-world MCP initialise
curl -X POST http://localhost:8000/api/mcp/ \
  -H "Authorization: Bearer <access-token>" \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -d '{"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"curl","version":"8"}}}'
```

---

## Available tools

Read-only tools surface the delegate's order book, position state,
signals, and venue market data. Write and decision tools
(`submit_manual_order`, `cancel_order`,
`submit_ai_review_decision`, `submit_market_view`) are gated by
per-tool permissions.
Only `submit_manual_order` is unconditionally guarded by
`TradingCapsEnforcer.guard`; `cancel_order` requires the caps enforcer
to be initialized, then the cancel service enters the guard only when
emitting a venue cancel command for a plan with a child venue order.
Plans without a child venue order use the bare cancellation transition
and do not enter the guard. `submit_ai_review_decision` is not wired
to `caps_enforcer_getter` at registration.

- **`list_instruments(exchange: str)`** — returns sorted native symbols
    for the exchange inventory. It is not wallet/operator scoped;
    read-only access is gated by `READ_MARKET_DATA`; the current
    `ai_delegate` named set contains this permission.

- **`get_order_instrument(exchange: str, instrument: str)`** — resolves the
    exact catalog UUID and discloses native quantity units, increments, contract
    multiplier, payoff/currency evidence, expiry, provenance and certification.
    It also reports cached tradability and application accounting refusals.
    Requires `READ_MARKET_DATA`; account eligibility, balances, risk caps and live
    activation remain unchecked. See [execution support](order-execution.md).

- **`list_orders(wallet_public_id?, status?, exchange?, instrument?,
    limit=50, offset=0)`** — paged read of the delegate's order
    history within accessible wallets. Requires `READ_ORDERS`.
    Surfaces `order_not_found` for inaccessible wallets
    (anti-enumeration).

- **`list_futures_keeper_rounds(wallet_public_id?, mode?, days=30,
    limit=50)`** — read-only rounds of the futures loop (the futures
    target keeper on Kraken Futures), newest first. The loop keeps its own
    journal and creates no trade commands, so these orders are not in
    `list_orders`, and `cancel_order` can't cancel them: every row has
    `source="futures_keeper"` and `cancelable=false`. A row names contract,
    side, size, average entry and exit price, fee (`fee_source` is
    `estimated` while an execution carries the assumed taker fee), result
    after fees without funding (`null` while `in_progress` or `unknown`),
    the funding that Kraken booked with its `funding_status`, the result
    with funding (`null` until that status is `complete`), times, and
    `initiator` (`strategy` for round 0 of a day, `operator` for
    a test started by hand). Requires `READ_ORDERS` (OAuth `snapper.read`)
    and covers the same wallets as `list_orders`, with the same
    `order_not_found` for inaccessible wallets.

- **`get_order_status(command_public_id: str)`** — single-order
    lookup keyed by the trade-command public id returned from
    `submit_manual_order`. Requires `READ_ORDERS`; unknown or
    out-of-scope command ids return `order_not_found`
    (anti-enumeration).
    Before the exchange has the order, `command_status` and `last_error`
    say whether it still waits, has expired or is refused, and why.

- **`list_positions(wallet_public_id?, exchange?, instrument?)`** —
    active positions across the caller's accessible wallets. Requires
    `READ_POSITIONS`; wallet scope violations return
    `position_not_found` (anti-enumeration). `realized_pnl` is cumulative for
    each `(instrument, mode, wallet)` projection across closed and open cycles
    (net of booked quote and applicable base execution fees and funding
    accruals; unpriced third-currency fees are excluded), whereas
    `position_cycle_public_id` identifies only the currently open cycle.

- **`get_position_cycle(cycle_public_id: str)`** — full open→close
    audit trail for a position cycle. Requires `READ_POSITIONS`;
    unknown or out-of-scope cycles return `position_cycle_not_found`
    (anti-enumeration).

- **`list_venue_account_states(wallet_public_id?, exchange?)`** —
    truthful venue account states (balances + open positions per
    wallet/exchange/mode) across the caller's accessible wallets, each
    mapped through the same fail-closed read surface as REST and carrying an
    always-present strict `reconciliation` object. Requires
    `READ_ACCOUNT_STATE`; the current `ai_delegate` named set does **not**
    contain this permission, so a delegate call returns `permission_denied`.
    Wallet scope violations return `account_state_not_found`
    (anti-enumeration). Consumers must trust the account's derived
    `effective_status` and its reconciliation object's independently derived
    `effective_status` / `is_authoritative` fields, not raw stored statuses.
    Reconciliation is authoritative only for a fresh, fully revalidated
    current `matched` or `mismatched` verdict; stale evidence and open drift
    episodes remain visible, while corrupt evidence is cleared.

- **`get_wallet_overview(wallet_public_id: str)`** — how one wallet stands, from
    stored values only: P&L, open positions (where each position's
    `realized_pnl` is cumulative for that `(instrument, mode, wallet)`
    projection across closed and open cycles, net of booked quote and
    applicable base execution fees and funding accruals while excluding
    unpriced third-currency fees, not scoped to the current open cycle),
    balances and margin per exchange,
    the value a live Kraken wallet holds besides euros, its loss budget, the
    trading mode, the stop, the limits and the 10 newest refused orders with
    their reason. A part that is `null` was not recorded, it doesn't mean zero.
    Requires `READ_ACCOUNT_STATE`. A token of the roles `admin`, `operator`,
    `viewer` or `auditor` has it, and so has an OAuth login with
    `snapper.account.read` (see
    [Account data for a web assistant](#account-data-for-a-web-assistant)). An
    OAuth login sees the wallets of the operator that was chosen on the consent
    page. Agents that write reviews or market views never get it. A foreign and
    an unknown wallet both return `wallet_not_found`.

- **`preview_order(order: PaperOrderPreview)`** — whether a paper order would be
    accepted now. It runs the checks of `submit_manual_order` and the limits of
    the login that asks, and stores, reserves and sends nothing. `order` has the
    fields of `submit_manual_order` without `idempotency_key`,
    `operator_public_id` and `ai_review_public_id`, and needs
    `wallet_public_id`. The answer has `would_be_accepted`, `refusal` with the
    limit, `value_usd`, `reference_price`, `estimated_fee`,
    `market_price_missing`, `ignored_flags` and `checked_at`. `reference_price` is the market price that values the order,
    with its currency, venue and time. `estimated_fee` has the amount, the
    currency, the rate (`PAPER_FEE_BPS`, or the one for futures) and the price
    it is based on: the price of the order, or the market price for an order
    without one. Both are `null` when they are unknown. A rate of zero gives a
    fee of zero without a currency. Paper charges this rate for every fill, so a
    maker order on Kraken can cost less. `market_price_missing` is true for an
    order without a price when the market has no current one: paper would accept
    the order and then cancel it without a fill. The answer doesn't say whether this login may
    send orders. Terms that don't fit together return
    `invalid_argument`. An order that fails later, but before the limits, returns
    the error code of a real order. Any
    exchange other than `paper` returns `live_preview_unavailable`. Access is the
    same as for `get_wallet_overview`.

- **`propose_order(order: PaperOrderPreview, reason, idempotency_key, replaces?)`**,
    **`list_order_proposals()`** and
    **`withdraw_order_proposal(proposal_public_id)`** — proposals for the owner
    of the login. They create no order. `propose_order` runs `preview_order`
    first and stores only an order that would be accepted now, else it returns
    `order_would_be_refused` or the code of the preview. A proposal waits 60
    minutes, at most 5 wait at once, and it can't be changed, only replaced.
    After a lost answer, repeat the call with the same `idempotency_key` and
    the same arguments. You get the stored proposal, not a second one.
    They need an OAuth login with the opt-in scope `snapper.propose`. The owner
    confirms or rejects each proposal in the web app, on the page of the orders.

- **`start_futures_test(instrument, side, size)`**,
    **`end_futures_test(instrument)`** and **`get_futures_keeper()`** — tests of
    the [futures target keeper](cli.md#futures-target-keeper) in `BTC-USD-PERP`
    or `ETH-USD-PERP`. They are always played (`dry_run`) with real prices, and
    no order is sent to Kraken. A test with real money stays the command
    `futures-keeper test-target` on the host.
    The answer comes at once and says only that something was asked for. The test
    begins within five minutes or not at all and ends after 60 minutes: see
    `get_futures_keeper`. Nothing is asked for (`futures_request_refused`) while
    the switch isn't `dry_run`, while another request waits, while a position is
    open in the contract, after the loss limit, and from 80 minutes before the
    strategy may open until it no longer may. `end_futures_test` ends only
    the open test and never a position of the strategy. After `futures_request_unknown` look at
    `get_futures_keeper` before you ask again.
    `get_futures_keeper` shows rehearsals only. Requests, positions and results
    with real money, the wallet, and whether the keeper trades live stay with the
    command `futures-keeper status` on the host.
    They need an OAuth login with the opt-in scope `snapper.futures`. The person
    who approved the login must be an active administrator at the time of the
    call, else the answer is `futures_keeper_needs_admin`.

- **`get_ohlcv(exchange, instrument, timeframe, since?, until?,
    limit=200)`** — OHLCV candles for a venue + instrument. Range
    mode (both `since` + `until` ISO 8601 UTC) returns chronological
    candles in the closed window; latest-as-of mode (both omitted)
    returns the most recent `limit` candles in DESC order. Allowed
    timeframes: `1m`, `5m`, `15m`, `1h`, `4h`, `1d`. Requires
    `READ_MARKET_DATA`; market data is public so no wallet scope
    applies.

- **`market_data_health(exchange?, channel?, symbol?, limit=50)`** —
    read-only per-feed health snapshot backed by the persisted
    `instrument_feed_health` projection (same source as
    `GET /api/market/feed-health`, with no external HTTP calls, no
    trading actions, and no inferred prices or rates). Requires
    `READ_SYSTEM_STATUS` (present in `ai_delegate`, `ai_reviewer`,
    `viewer`, `auditor`, `operator`, and `admin`; absent from
    `ai_researcher`). Optional filters accept Snapper's lowercase
    venue `exchange` (normalized to lowercase), feed `channel` (for
    example `ticker`, `trade`, `ohlc:1m`), and wire-format `symbol`
    (for example `BTC/USD`, `PI_XBTUSD`). Output is deterministically
    ordered by `(exchange, channel, symbol, coordinator)`, bounded by
    `limit` (default `50`, clamped to `200`) with `truncated`,
    `total_count`, `returned_count`, and full-match `counts`. Stale
    rows are retained. Each feed reports the publisher snapshot time
    (`snapshot_at`), latest receipt at Snapper (`last_seen_data_at`),
    evaluation time (`checked_at`), and explicit `status`
    (`healthy`, `stale`, or `unknown`), and a closed-vocabulary
    `reason` against explicit thresholds (`snapshot_stale_after_seconds`
    = `90`, `data_stale_after_seconds` = `300`). Missing or unmatched
    queries remain visible as a single `observed: false` `unknown`
    entry (`reason="no_matching_feed"`). Pending, failed, naive,
    future, or contradictory rows never classify as `healthy`, and
    raw `last_error` text, logs, and secrets are never relayed.
    A receipt before the latest confirmation cannot prove liveness after
    a reconnect (`awaiting_current_data`). In addition to per-symbol
    rows, `details.candle_build_lag` reports live trade-candle build
    delay snapshots (`exchange`, `status` in `healthy`/`elevated`/`behind`,
    `lag_seconds`, `completed_through`, `heartbeat_at`,
    `threshold_seconds`, `duration_seconds`) observed from recent feed
    heartbeats (filtered by `exchange` when provided). The per-symbol
    table itself does not record venue event times, so a healthy
    subscription row alone cannot establish quote freshness.

- **`list_recent_signals(since, instrument?, strategy?, exchange?,
    wallet_public_id?, limit=50)`** — strategy signals fired after
    a watermark, ordered by `fired_at` DESC. `since` is REQUIRED ISO
    8601 UTC. Requires `READ_SIGNALS`; surfaces `signal_not_found`
    on wallet scope violation (anti-enumeration).

- **`get_latest_research()`** — returns the complete current market-view
    artifact, including its ordered source citations, at the server clock.
    Requires `READ_MARKET_VIEWS`. When no causally eligible, unexpired view
    exists, the successful envelope carries `details.market_view = null`.

- **`list_market_views(limit=10)`** — the newest market views, valid or not,
    1 to 100 of them. The list has no more pages. Each view has its IDs,
    trigger, times, regime, bias, confidence, horizon and sources, and a
    `status` that is right at `checked_at`:

    - `current`: the one view that `get_latest_research` returns.
    - `expired`: its `valid_until` is over.
    - `replaced`: its time isn't over, but a newer view counts.
    - `upcoming`: its `as_of` lies in the future.

    Only a `current` view is valid. Requires `READ_MARKET_VIEWS`. See
    [who sees the history](#who-sees-the-history).

- **`get_market_view(market_view_public_id: str)`** — one complete market view
    by the `public_id` of the list, with the same `status` and also with
    `rationale`, `key_risks` and `next_events`. An unknown ID and a text that is
    no ID both return `market_view_not_found`. Requires `READ_MARKET_VIEWS`.

- **`list_research_rounds(limit=20)`** — the newest research rounds, 1 to 100 of
    them, with trigger, times and `status`: `waiting` (`pending` in the
    database), `finished` (`completed`), `replaced` (`superseded`) or `expired`.
    A finished round and its market view have the same
    `research_round_public_id`. Requires `READ_MARKET_VIEWS`.

- **`list_ai_reviews(filters?, since?, until?, limit=20, offset=0)`** —
    finished AI reviews, newest first. The list has exactly the reviews that
    `get_ai_review_aftermath` opens for the same login: the review is finished
    and the delegate holds an active grant for its wallet and instrument now.
    The database checks this in the query itself, so neither a page nor
    `total_count` tells that there are other reviews.

    - `filters` is an object. All of its fields are optional and all that are
        set must match: `wallet_public_id`, `exchange`, `instrument`,
        `strategy_public_id`, `status` (`resolved_approved`,
        `resolved_rejected`, `timeout` or `superseded`) and `decision`
        (`approve` or `reject`). An unknown field is an error. A wallet outside
        the grants and a wallet that doesn't exist both give an empty list.
    - `since` and `until` limit the time of creation. They are ISO 8601 times
        with a zone. `since` belongs to the range, `until` doesn't. Without
        `until` the range ends now.
    - `limit` is 1 to 100, `offset` is 0 to 10000. The answer names the `until`
        that it used. Send it with the next page, then new reviews don't move
        the pages. A review that was still open for the first page and finishes
        before the second can move them by one.

    Each review has `review_public_id`, `status`, `decision`, `created_at`,
    `deadline`, `resolved_at`, `wallet_public_id`, `exchange`, `instrument`,
    `instrument_public_id` and `strategy_public_id`. The prompt, the signal and
    the reasons of the AI are never in the list. Requires `READ_SIGNALS` and a
    registered AI delegate. See [who sees the history](#who-sees-the-history).

- **`get_ai_review_aftermath(review_public_id: str)`** — read-only
    projection for a terminal CONSULT round. Returns the complete persisted
    review plus orders, executions/fills, position-cycle transitions, and
    current position snapshots for the review's wallet and instrument over
    the inclusive `[created_at, as_of]` window. Requires `READ_SIGNALS`, a
    registered AI delegate, and a currently active grant for that exact
    wallet and instrument. Unknown and out-of-scope reviews both return
    `review_not_found`; pending and fanout-dispatched rows return
    `review_not_terminal`. Executions include stable order, instrument, mode,
    and scope-sequence lineage even when the order itself predates the window.
    The tool never changes review state or emits an audit event.

- **`submit_market_view(research_round_public_id, payload)`** — validates a
    strict `SubmittedMarketView` JSON object and completes the target pending
    research round atomically. Requires `SUBMIT_MARKET_VIEW`. Sources are
    submitted inline as `{url, title, retrieved_at}` objects; identity,
    trigger, status, and `submitted_at` are server-owned. Success returns
    `market_view_public_id`. A missing or no-longer-pending round returns
    `research_round_not_pending`; invalid source/rationale defenses return
    `invalid_market_view`.

- **`submit_manual_order(exchange, instrument, instrument_public_id,
    side, order_type, quantity, idempotency_key, wallet_public_id?,
    price?, stop_price?, operator_public_id?, ai_review_public_id?,
    leverage?, post_only?, reduce_only?)`** —
    enqueues a trade command under the delegate's user_public_id
    with `source_surface='mcp'` + the caps check from
    `TradingCapsEnforcer.guard`. Requires `CREATE_ORDERS`, rejects
    out-of-membership `operator_public_id` values when the caller's effective
    grant lacks `impersonate:operator`, rechecks wallet scope against active
    grants on every call, and fails closed on any cap violation.
    The required `idempotency_key` accepts at most 64 characters, matching REST;
    longer keys fail validation before persistence.
    A retry with the same `idempotency_key` never sends a second order. A
    refusal returns `success: false` with `error_code`, `message` and
    `details.outcome`:

    - Same arguments: the first try's stored outcome, which is
        `order_already_submitted` (`outcome: sent`, with `command_public_id`
        and its status), its stored refusal code (`refused_before_sending`,
        a new try needs a new key), or `order_outcome_unknown`.
    - Other arguments: `idempotency_key_reused` with `payload_matches: false`.
        This request sent nothing; the first order with this key may be out.
    - A plan that can't be read, belongs to another user, or was stored
        without a request digest (every plan stored before digests existed):
        one identical `idempotency_key_reused` answer with
        `payload_matches: null`.
    - A refusal of the checks that run first (permission, scope, venue,
        modifiers, instrument, tradability, instrument specification):
        unchanged when no plan holds the key; the stored outcome when the plan
        is the caller's own and every access check passed; otherwise the
        refusal's code and reason with `outcome: unknown`.

    Every `outcome: unknown` answer carries `send_again: false`: check
    `list_orders` before you use a new key. Only a stored refusal, or no plan
    at all for the key, lets an answer say `refused_before_sending` or ask for
    a new key.
    Validates order params with the same evaluator rule as REST:
    `price` is required for `limit`/`stop_limit` and `stop_price` is
    required for `stop`/`stop_limit` order types.
    `wallet_public_id` is optional — when omitted, Snapper resolves the
    caller's single accessible wallet for the derived mode; multiple candidates return
    a structured `wallet_ambiguous` envelope and zero candidates
    `wallet_unresolved` (a blank string returns `invalid_argument`).
    Uses its own preparation path and shares admission policies with REST.
    The execution venue determines the mode: Paper uses Paper mode and other
    venues use live mode. Product, exact identity and Paper source-profile
    checks apply before command creation; see [order execution support](order-execution.md).
    Live Kraken spot commands also reserve exposure against the wallet's
    shared 100 EUR default cap, across all principals. The cap includes
    positions, working remainders and unsettled orders. An exit covered by
    held inventory is not subject to it. A margin exit needs `reduce_only`. A cap violation
    returns `live_wallet_exposure_cap_exceeded`. Missing, failed or stale
    wallet evidence returns `live_wallet_exposure_unverifiable`.
    See [live trading settings](configuration.md#live-trading-interlock-kill-switch).
    `leverage`, `post_only`, and `reduce_only` are optional execution
    modifiers threaded to the same destinations the REST route uses,
    with default optional plan keys omitted and durable command-column defaults
    retained:

    - `leverage` (int, default absent) goes to the plan params only
        when supplied, and always to the `trade_commands.leverage`
        column. Trading caps measure full notional using the supported product's
        quantity and monetary dimensions; leverage does not raise those caps.
    - `post_only` (bool, default `false`) reaches the venue since
        migration 0051 carried it onto the `trade_commands` column the
        executor builds its request from. Before that it was plan-params
        metadata only and nothing downstream could act on it.
    - `reduce_only` (bool, default `false`) goes to the
        `trade_commands.reduce_only` column, and is forwarded on both
        Kraken spot paths as well as Kraken futures.

    **Modifiers are fail-closed: a flag either reaches the exchange or
    the submit is refused.** Persisting an order the caller believes is
    constrained and then submitting it unconstrained is the failure this
    rules out — a caller told nothing went wrong has no way to learn the
    protection was dropped.

    Which flags survive is a property of **our client**, never of the
    exchange, and the refusal messages say so. Kraken spot's API accepts
    all three; what varies is what Snapper sends:

    | flag | `kraken` | `kraken_futures` | `kraken_equities` | `walutomat` | `paper` |
    |---|---|---|---|---|---|
    | `leverage` | yes | no | no | no | no |
    | `post_only` | limit, stop_limit | limit | no | no | no |
    | `reduce_only` | yes, margin only | yes | no | no | no |

    These are client modifier capabilities. They do not override the separate
    product refusal: tokenized and derivative creation remains unavailable.

    A venue absent from that table honours nothing, so a venue added
    later cannot silently inherit permission to accept a flag its client
    drops.

    The refusals, and why each is worded the way it is:

    - `order_flags_unsupported` — the venue's client does not send the
        flag. The message says **Snapper** does not send it, never that
        the exchange lacks the feature, because a caller acting on the
        latter would go hunting for a different venue when the real
        remedy is a different client.
    - `leverage_not_an_order_parameter` — `kraken_futures` only. Futures
        trade on leverage; it is simply not an order field there but a
        per-symbol account preference, set separately and outliving the
        order. Snapper does not set it on the caller's behalf: it is
        account-wide for the symbol, so one manual order would silently
        re-lever every other position on it. A refusal is recoverable;
        a silent re-lever is not.
    - `post_only_order_type_unsupported` — maker-only constrains an
        order that rests on the book, so it cannot apply to one that
        must take liquidity. The two Kraken venues differ on exactly
        this: a spot `stop_limit` reaches the wire with `oflags=post`,
        while a futures `stop_limit` maps to `stp` and the flag is
        dropped with no error, which is why the gate keys on the
        (venue, order type) pair.
    - `reduce_only_requires_margin` — `kraken` only. Spot binds the
        clamp to a margin position and a cash order has none. The rule
        is venue-scoped on purpose: `kraken_futures` carries
        `reduceOnly` with no leverage precondition, and applying the
        spot rule there would make the flag unreachable in both
        directions, since futures also refuse per-order leverage.

        It is enforced at this boundary and deliberately **not** in the
        exchange client, which serves every producer of the flag. The
        strategy engine's closing order, the paired-execution guard
        scanner's protective flatten, and the bracket and trailing-stop
        exits all emit `reduce_only` with no leverage; a client-side
        version of the rule would refuse every one of them, leaving spot
        positions that can be opened and never closed.

    **`paper` accepts these flags as inert simulation inputs.** Their inertness
    is disclosed. Exact instrument and supported cash-source admission still
    apply; accepting a modifier does not admit a contract or tokenized product.

    REST and MCP share modifier, product and source-profile admission policies.
    - **`inert_flags`** on every accepted envelope lists the requested
        flags the resolved venue will not act on. Now that every other
        venue refuses instead, `paper` is the only thing that can make
        this non-empty — which is exactly why the field survives the
        move to fail-closed rather than becoming dead. The key is always
        present and is an empty list when every requested flag is
        honoured, so a caller can read it unconditionally and can tell
        "nothing inert" apart from "an older server that never
        disclosed". A flag that is set and read by nothing is otherwise
        a silent lie by omission: the submit succeeds, so the caller
        concludes the constraint was applied.

- **`cancel_order(plan_public_id, idempotency_key)`** — cancels an
    active execution plan via the same `PlansCancelService` REST
    goes through. Idempotent: same `idempotency_key` on retry
    returns the current plan state without re-executing. Requires
    `CANCEL_ORDERS`; unknown and out-of-scope plans collapse to
    `order_not_found` (anti-enumeration).

- **`submit_ai_review_decision(review_id, decision, rationale?)`** —
    REST counterpart to the
    `POST /api/ai-reviews/{review_public_id}/decision` route for
    the in-process MCP surface; lets the delegate approve or
    reject a pending CONSULT review. `review_id` is the UUID7 of
    the `ai_reviews` row. Requires `submit:ai_review_decision`. Tool-catalog
    visibility, the tool's call gate, and the REST route all answer to one
    shared capability projection, so a token that can see the tool can also
    call it and behaves identically on either transport. A legacy branch also
    admits decision-capable tokens inside the pre-versioning window — a
    permission-scope version that is absent (the production delegate token
    predates scope versioning entirely) or a literal `1` — provided the role
    ceiling grants the decision permission, carries no `manage:users`, and the
    token retained `create:orders`. Order-creation authority alone reaches the
    decision write on neither surface: a create-only `operator` token is denied
    at any version, and a create-only `admin` token is denied even with an
    absent version. The review service also
    verifies the caller has an active operational delegate lifecycle identity
    and scope grant for the review wallet and instrument. Any such delegate
    may decide after fanout opens (or once the review has entered
    `fanout_dispatched`); while a review is `pending` and before
    `fanout_after`, only the selected delegate may decide. Another delegate
    receives `not_selected_before_fanout`. A delegate racing an already-resolved
    review receives `review_already_resolved_by_peer`. Not gated
    by the caps enforcer (the underlying review-decision path does
    its own SCD2 close-and-insert + bus fanout).

| Wake recovery tool | Required permission | Result |
| --- | --- | --- |
| `list_pending_ai_reviews(limit=10)` | `submit:ai_review_decision` | `details.reviews`, up to 50 CONSULT reviews in deadline order. Each item includes the review, strategy, wallet, and instrument public IDs, side, strength, the WebSocket consult's `signal_envelope` and `instrument_metadata`, `created_at`, and `deadline`. |
| `list_pending_research_rounds(limit=5)` | `submit:market_view` | `details.rounds`, up to 20 rounds in creation order. Each item includes `round_public_id`, `trigger`, `created_at`, `expires_at`, and `superseded`. |

Both tools require a positive integer limit and return a successful empty
list when no work is eligible. Review discovery uses the same decision
capability and current wallet/instrument grant as submission. While the
review is pending and its fanout window has yet to open, only the selected
delegate can see it. Once the window opens or the row reaches
`fanout_dispatched`, any delegate with the grant can see it until it reaches
its deadline or a terminal state. Side and strength are null when absent
from the stored signal.

Research rounds use the same latest-wins lifecycle as `submit_market_view`.
Only the pending round can accept a submission. Completed, superseded, and
expired rounds are excluded. Pending rounds report `superseded: false` and
`expires_at: null` because the lifecycle currently has no wall-clock expiry.

The tool catalog is discoverable via the MCP `tools/list` JSON-RPC
method:

```bash
curl -X POST http://localhost:8000/api/mcp/ \
  -H "Authorization: Bearer <access-token>" \
  -H "Content-Type: application/json" \
  -H "Accept: application/json, text/event-stream" \
  -d '{"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}}'
```

---

## CONSULT wake path (runbook)

When a wake-driven MCP client receives a generic prompt without event IDs,
call `list_pending_ai_reviews` with a delegate token or
`list_pending_research_rounds` with a researcher token. Use the returned
`review_public_id` as `review_id` for `submit_ai_review_decision`, or use
`round_public_id` as `research_round_public_id` for `submit_market_view`.
Listing leaves review and round state unchanged and writes no audit events.
Work can resolve or be superseded between discovery and submission, so
handle the submit tool's normal lifecycle errors.

A strategy issues a CONSULT round via the `create_ai_review_and_await`
primitive; the service admits it only when an eligible delegate's
`ai_delegates.last_seen_at` is inside the heartbeat window (default
15s). Liveness is maintained by the delegate's WebSocket session: the
connect handshake bumps `last_seen_at`, and every client ping re-bumps
it (throttled server-side to at most one write per 5s per delegate).
Admission ranks the review owner's own live delegate first, then uses
immutable delegate creation time and public ID for deterministic fallback
order. A timeout releases the selected delegate's in-flight counter; it does
not penalize that delegate or let heartbeat arrival timing reorder the next
consult.
The bundled `HeartbeatConsult` strategy exercises the full loop with
one consult per 1h candle and, on approval, a paper signal at the
configurable `heartbeat_signal_strength` param (default `0.0` =
target-flat, opening no position; a value in `[0.0, 1.0]` opens an
actionable paper long so the signal→order→fill→position plane is
exercised — still paper-only by construction). When `flatten_on_reject`
is `true` (default), a `RESOLVED_REJECTED` outcome emits an unattributed
target-flat signal (`strength=0.0`, no AI-review citation) so held paper
positions flatten instead of staying frozen; timeouts never emit. Its
process config must
supply UUID7 `ai_review_user_public_id` and `ai_review_strategy_public_id`
params plus a scoped wallet/operator pair whose grant covers the output
instrument.

Every `HeartbeatConsult` envelope also attempts to include a `macro`
cross-asset snapshot built at consult time from complete persisted 1m
`kraken_equities` candles. `macro_contract_symbol` defaults to the product
root `MNQ` (Micro Nasdaq-100 future). A product root needs no quarterly
action: the strategy reads the two nearest quarterly contracts and uses the
nearer one until its newest candle lags the next contract by more than
`macro_stale_after_minutes` (default `10.0`) or it expires (third Friday,
08:30 in Chicago, or the last US trading day before it when that Friday is a
stock market holiday). A full symbol such as `MNQH7-CME` pins one contract and
never rolls. The macro section is omitted when the newest candle is too
old: from before the last session while CME is closed, or from before the
previous session while it is open. An expired contract therefore never
reaches the reviewer. The snapshot carries `symbol`, `as_of` (the time of the newest
candle, not of the consult), server-computed `age_minutes`, `session`, `change_1h_pct`,
`change_since_session_open_pct`, and `realized_vol_24h_pct`. The change
fields use the latest complete print against the print at least one hour
earlier and the current CME session's opening price, while realized
volatility is the population standard deviation of one-minute simple
returns from the 24 wall-clock hours ending at the last print.

Session state reuses the shared CME calendar. A fresh open-session feed
reports `session: "open"`. If CME is open but the newest candle is older
than the configured threshold, it reports `session: "halted"`, adds the
presence-only `stale: true` key, and sets all three derived values to
`null`. Scheduled daily, weekend, and holiday closures instead report
`session: "closed"` without a `stale` key: the last print remains the
calculation anchor and its honest age and available values remain in the
envelope. No proxy series is substituted during a closure. Macro and
traded-market snapshot failures are independent and fail-soft, so either
section may be omitted without preventing the consult.

Integration-owner steps to arm the wake surface:

1. Mint a delegate (`POST /api/ai-delegates`) and grant it scope on
    the strategy's `(wallet, instrument)` pair.
2. Run `snapper-mcp watch` with the delegate token. The default
    subscription already includes the `ai_reviews.` family; each
    `ai_review.request` frame appears as one JSONL line on stdout.
3. Wire the watch stdout into the monitoring host (for example a
    Claude Code monitor primitive) so a request frame wakes the
    delegate's session. This host-side wiring lives outside this
    repository by design — any host able to read a subprocess's
    stdout can implement it.
4. The woken delegate reads the frame's `review_public_id` and passes
    it as the `review_id` argument of the `submit_ai_review_decision`
    MCP tool before the review deadline (default 25s for
    `HeartbeatConsult`); the strategy resumes with the outcome, and a
    `decision_ack` frame follows on the same `ai_reviews.` family.

The standalone delegate runner requests `ai_reviews.` and
`delegates.<delegate_public_id>.control` in the same subscribe frame. The
control topic requires the connection's own delegate UUID7, effective
`create:orders` and review-decision authority, and a credential without
`impersonate:operator`. The legacy decision compatibility rule also applies.
Each control subscription uses the full topic name.

The runner accepts a partial acknowledgement that still grants
`ai_reviews.`. It applies boot control state from `auth_complete.control`
only when the acknowledgement also lists its control topic in `topics`.
The runner's control contract expects a top-level `delegate.control` frame
with `state` (`active` or `on_hold`) and a non-negative integer `revision`.
It echoes applied state in a `delegate.control_applied` frame with
`protocol: "delegate-control-v1"`, `state`, and `applied_revision`.

The request is published once to every delegate whose grant passes the bridge
scope filter. Before the persisted `fanout_after` instant, only the selected
delegate may resolve it; another granted delegate receives
`not_selected_before_fanout` with `fanout_opens_at` for retry. At the exact
opening instant and afterward, any granted delegate may win the resolve CAS.
The fanout scanner changes database state only and publishes no second request
frame.

After a watch reconnect, `GET /api/ai-reviews/pending` is the
catch-up read for reviews whose fanout window (`fanout_after`,
default creation + 30s) has already opened while the delegate was
offline. Short-deadline rounds such as `HeartbeatConsult` (25s) time
out before that window opens, so a missed heartbeat frame is simply
lost and the next 1h round retries — the catch-up read matters for
strategies configured with deadlines longer than the fanout window. The route
requires `READ_SIGNALS` plus the caller's active operational
`delegate_public_id`; the second condition is lifecycle state rather than a
role gate.

For a round that already became terminal while the delegate was away,
call `get_ai_review_aftermath(review_public_id)` or its REST mirror,
`GET /api/ai-reviews/{review_public_id}/aftermath`. The returned `as_of`
anchors every temporal row in the projection, while `window_started_at`
is the review's persisted `created_at`. This is retrospective evidence only:
it does not reopen the review and grants no order authority.

Callers with `read:ai_reviews`, including the current `viewer`, `auditor`,
`operator`, and `admin` sets, audit what the AI decided through
`GET /api/ai-reviews`. A caller with effective `read:all_scopes` or
`impersonate:operator` sees every operator's reviews; every other reader is
narrowed server-side to its explicit operator memberships. The route returns
`AdminAiReviewListResponse` (`items` + `count`) with the full per-row outcome:
`status`, `decision`, `rationale`, `resolution_mode`, and the responding
delegate. It accepts optional exact-match `status`, `wallet_public_id`, and
`strategy_public_id` filters plus a `limit` (1-500, default 100), newest first.
Unlike `/pending`, it is not keyed by the delegate identity and returns
terminal decided rows rather than only pending ones.

---

## Safety caps

Every delegate has its own `user_trading_caps` row. All fields are
optional; `null` means "unbounded on this axis".

A live submit requires an active row with at least one configured
quantity, open-order, or daily-notional cap. A missing row or a row with
all submit caps unset yields `live_caps_row_required`. Each live order
also has an independent EUR notional ceiling that applies to all order
producers and all roles. See [live trading settings](configuration.md#live-trading-interlock-kill-switch).

- `max_order_quantity_per_instrument` — JSON dict
    `{instrument_public_id: max_qty}` keyed by the Snapper instrument
    UUID7 (NOT the native venue symbol). The delegate API accepts only
    a JSON dict or `null`; a scalar value stored directly on the caps
    row (legacy/manual writes) is applied to every instrument by the
    enforcer, but cannot be set via `POST`/`PATCH /api/ai-delegates`.
- `max_open_orders` — all-time count of the delegate's in-flight
    commands (every non-terminal status: `created/dispatched/
    direct_dispatched/accepted/partially_filled`).
- `max_daily_notional_usd` — rolling 24h sum of `submit_quantity *
    submit_price` per prior non-rejected LIVE command (`mode='paper'`
    history is excluded: paper commands carry a simulator reference
    price and simulated notional must not consume the live allowance;
    raw submit-time price, no USD re-conversion; prior live market
    orders with no submit price are skipped with a WARN log), plus the
    new submission's USD-converted notional via the USD price oracle
    (the newest active 1m candle supplies evidence for each instrument and FX plane).
    Stale or missing candle evidence yields a `price_unavailable` caps violation.
    The current submission is evaluated regardless of mode.
    Submit-time commitment basis; partial fills don't change
    accounting.
- `max_cancels_per_minute` — sliding-window cancel rate.

Caps are enforced at trade-command insert sites via the
`TradingCapsEnforcer.guard()` surface — `submit_manual_order`
routes through it unconditionally; `cancel_order` requires the caps
enforcer to be initialized and only enters the guard when the cancel
service emits a venue cancel command for a plan with a child venue order
(the bare cancellation transition skips the guard). The other MCP tools
(`submit_ai_review_decision`, etc.) are not currently wired to
`caps_enforcer_getter` at registration.

Update caps via `PATCH /api/ai-delegates/{id}` with
`manage:ai_integration`. The write is SCD2 close+insert, so cap history is
auditable.

---

## Kill switch + deactivation

`POST /api/ai-delegates/{id}/deactivate` runs the same code path as
the shared user-deactivation flow:

1. SCD2 close+insert on the `users` row flipping `is_active=False`.
2. `TokenManager.revoke_user_sessions` loads every
    `user_active_tokens.jti` for the delegate, flips `revoked_at=NOW()`
    in one SQL UPDATE, and seeds the in-memory JTI blacklist with a
    10-second grace period.
3. `UserService.deactivate_user` publishes `admin.user_deactivated`
    on the bus as the immediate fanout path (sole publisher).
4. Every Snapper instance's `WebSocketAuthManager` subscribes to the
    topic and closes matching WebSocket connections with code `4003`.
5. Every Snapper instance's `TokenManager` subscribes to the topic
    and evicts matching verify-cache entries via
    `invalidate_user_cache`.
6. Every lifespan-wired `WebSocketAuthManager` and `TokenManager`
    also runs a DB-backed fallback scan against the SCD2-active
    `users.is_active` row, so broker outages delay fanout by the
    5-second scan interval (`DEACTIVATION_FALLBACK_SCAN_INTERVAL_S`)
    rather than by token expiry or reconnect.

Latency: the token inventory is revoked before the deactivated-user
bus event is published. Existing positive verify-cache entries are
evicted when each instance receives `admin.user_deactivated`; if the
bus listener is unavailable, the fallback scanner evicts cache entries
and closes matching WebSockets by reading the committed
`users.is_active=False` row. The local JTI blacklist is consulted
before the LRU but has a 10-second grace window, so requests that race
deactivation can still complete.

In-flight MCP tool handlers are **not** force-cancelled. The
guarantee is narrowly "later MCP requests are rejected once the
inventory/cache revocation path has observed the kill switch."

---

## Rate limits

Outgoing exchange REST traffic is measured by the process-local
`RestCallTracker`, exposed through `GET /api/metrics/rest-rate`. Call paths
using its `acquire()` method also wait for local per-exchange capacity; this
is not a deployment-wide quota shared by every container. MCP-specific rate limits are enforced
by a separate middleware on `/api/mcp`, keyed per bearer token (its
`jti`):

- Billable calls (chiefly `tools/call`) spend `60/minute` per token,
  plus a `600/minute` backstop shared by all tokens of one principal.
- Handshake traffic spends only its own `600/minute` per-token
  budget, so client restarts never eat the tool budget. That traffic
  is `initialize`, `ping`, `notifications/*`, `tools/list`,
  `resources/list`, `resources/templates/list` and `prompts/list`
  POSTs, plus non-POST session requests that reach the limiter.
- A handshake POST is recognised only when it declares an ASCII
  `Content-Length` of at most 64 KiB, delivers no more than it
  declared, and its body is a single JSON-RPC request or notification
  that the MCP SDK decodes and validates exactly as the transport
  does. Without that
  header, over 64 KiB, overrunning its declaration, or invalid, it is
  billable. The limiter reads at most the declared length and
  replays exactly what it read to the transport.
- A client that disconnects while its body is being read is billed
  but not dispatched. The request is closed out with a
  `client_disconnected` 400 that no client receives.
- JSON-RPC batches are billable; the transport rejects them anyway.
- Counters live in the process-local in-memory store, so each backend
  process enforces its own budgets. If a shared store is configured
  and another worker wins the race for the last slot, the request is
  rejected rather than admitted over quota.

The per-delegate `max_cancels_per_minute` cap then applies on top
inside `cancel_order`. Bursts are served best-effort;
sustained abuse over published exchange limits (Walutomat 20 req/s,
Kraken 15 req/s, Polygon 5/min) surfaces as
`REST utilization …% of limit` log entries — WARNING at 80% and ERROR
at 95% utilisation, rate-limited to one log per exchange per 60 s.

---

## Error catalog

Transport and middleware failures on `/api/mcp` use standard HTTP status
codes plus a Snapper-specific `error_code` in the JSON body. Clients
should branch on `error_code`, not on status text.

Envelope-based MCP tools return a normal MCP `CallToolResult` instead:
the single `TextContent.text` entry contains JSON with `success`,
`error_code`, `message`, and `details`, and `CallToolResult.isError`
mirrors `not success`. A few older tools still return raw dictionaries
on success or surface FastMCP `ToolError`/permission exceptions on
failure; client code should handle both shapes until those tools are
migrated.

| Status | `error_code`               | When it fires                                    | Client action                                         |
| ------ | -------------------------- | ------------------------------------------------ | ----------------------------------------------------- |
| 503    | `feature_disabled`         | Flag is off or cannot be read                    | Show "AI Integration disabled" banner                 |
| 429    | `rate_limit_exceeded`      | Per-token MCP quota or principal backstop hit    | Back off and retry after `Retry-After` seconds        |
| 503    | `mcp_unavailable`          | Repository dep unavailable (lifespan not ready)  | Retry with backoff                                    |
| 401    | `missing_bearer_token`     | No `Authorization: Bearer …` header              | Prompt user to authenticate                           |
| 401    | `invalid_bearer_token`     | JWT signature/expiry/blacklist/inventory failure | Long-lived AI-principal tokens have no refresh token; deactivate and recreate the principal, then update the client's bearer token. Interactive sessions can use `POST /api/auth/refresh`. |
| 401    | `user_deactivated`         | Owner account deactivated                        | Prompt re-login; don't auto-refresh                   |
| 401    | Refresh token redeemed     | Replay of a spent refresh JWT                    | Re-login                                              |
| 401    | Authentication required *(detail string, no error_code)* | Session cookie flow — deactivated account, revoked session, or expired token fails DB-backed verify; require_authentication collapses all of these into one generic 401 | Re-login |
| 403    | MCP write helpers: `wallet_out_of_scope:` *(prefixed message)* / REST: `"Wallet not in accessible set"` *(detail string)* | Mutating tool targets a wallet outside the caller's scope. The helper path raises `PermissionError(f"wallet_out_of_scope: ...")` lifted by FastMCP into a `ToolError`; REST raises `HTTPException(403, detail="Wallet not in accessible set")` from `server/scoping.py`. Tool-level read/cancel paths may instead return structured anti-enumeration envelopes such as `order_not_found`, `position_not_found`, or `signal_not_found`. | Pick a wallet the caller still has a live grant on    |
| 403    | MCP write helpers: `operator_out_of_scope:` *(prefixed message)* / REST: `"Operator not in accessible set"` *(detail string)* | Same write-helper shape as the wallet variant. Callers lacking effective `impersonate:operator` must pick an operator from their authenticated set; an effective grant containing that permission has global operator scope. Read/cancel tools can intentionally collapse out-of-scope and not-found cases into structured not-found envelopes to avoid leaking resource existence. | Pick an operator from the caller's authenticated set unless its effective grant contains `impersonate:operator` |

Delegate CRUD:

| Status | Detail                                 | When it fires                                               |
| ------ | -------------------------------------- | ----------------------------------------------------------- |
| 401    | Requires populated `user_public_id`    | Principal has blank `user_public_id` (older token rollout)  |
| 403    | `Permission 'read:ai_integration' required` | Token lacks delegate list/detail visibility |
| 403    | `Permission 'manage:ai_integration' required` | Token attempts delegate or researcher creation, delegate update, or delegate deactivation without the management permission |
| 404    | `Delegate not found`                   | Unknown ID OR cross-tenant (no existence leak)              |
| 409    | `Could not derive a unique username …` | Label slug collides 8+ times (pathological)                 |
| 409    | `Operator … already owns N active AI delegates (limit M)` | Integration owner hit the configured `max_ai_delegates_per_owner` cap; deactivate an existing delegate before creating another |
| 422    | `Operator '<id>' is not in …`          | Caller without effective `impersonate:operator` picked `operator_public_id` outside its claim set |
| 422    | `Caller has no primary operator …`     | No explicit operator and no primary → binding is ambiguous  |

---

## Security model

### Token lifetime

- Interactive session access tokens live **15 minutes** (configurable via
    `auth_access_token_expire_minutes`). AI delegate and researcher access
    tokens are PAT-style and live for `LONG_LIVED_TOKEN_EXPIRE_DAYS`
    (about 3 months / 90 days); integration owners rotate them on the cadence
    that fits their key-management hygiene, and revocation is immediate through
    principal deactivation rather than waiting for expiry.
- Refresh tokens on the login/refresh route path currently live
    `auth_refresh_token_expire_days` (default **7 days**). The
    `remember_me` request field is accepted by the schema but is not
    currently threaded into token creation.
- Refresh rotation is **atomic**: one DB transaction revokes the old
    refresh JTI AND persists the new access+refresh pair. Replay of
    a spent refresh JWT fails with 401 `Refresh token already
    redeemed` — the transaction rolls back cleanly.

### Inventory-based revocation

`user_active_tokens` is the ground truth for "is this JWT still
valid?". Every mint persists a row; every verify consults it via a
30-second LRU. Deactivation flips `revoked_at=NOW()` in one UPDATE
and fans out a bus event so every cross-instance LRU evicts the
matching entry on receipt.

### Inventory-based token purpose

The same row is also the ground truth for "what is this JWT FOR?".
Every DB-backed verify entry point takes a required
`expected_token_type` — `access` at REST, MCP and the WebSocket
upgrade; `refresh` only at refresh rotation — and a credential is
accepted only when its row is unrevoked, unexpired, owned by an
active user, typed as the caller demanded, and naming the same `jti`
the JWT was signed with (with the `refresh_` `jti` prefix agreeing
with the row's type). A mismatch fails closed and emits the
structured `token_purpose_mismatch` security event naming the
expected and actual purpose, never the credential.

No purpose CLAIM is required inside the JWT, and none may be added:
the long-lived delegate tokens already in the field predate the idea
and carry a bare UUID `jti` with no `permission_scope_version`.
The issuer has written `token_type` on the hash-bound row since
before those tokens were minted, so the row works identically for old
and new credentials. `snapper token preflight --token-file PATH`
confirms, read-only and before a deploy, that a given live credential
still resolves to an active unrevoked `access` row with a matching
`jti`; it prints neither the token nor its hash.

### No secrets leaked at rest

Delegate password hashes are bcrypt-derived from 32 bytes of
cryptographically random data the integration owner never sees. An attacker
with DB read rights cannot brute-force the hash.

### Single-publisher invariant

`UserService.deactivate_user` is the SOLE publisher of
`admin.user_deactivated` across the entire process. `TokenManager`
and `WebSocketAuthManager` are pure subscribers/fallback readers: they
evict + close on receipt or on DB scan, but never emit the event
themselves. This holds for interactive-user deactivation and delegate
deactivation (the route reuses `UserService.deactivate_user`).

### MCP transport = Streamable HTTP

The MCP endpoint uses Model Context Protocol's Streamable HTTP
transport. No cookies, no CSRF on MCP calls (bearer header bypass).
Every tool call opens a sub-request inside the same
bearer-authenticated HTTP connection.

---

## Web AI connectors (OAuth)

Browser-hosted AI assistants connect to Snapper over HTTPS using the
Streamable HTTP MCP endpoint at `https://<your-snapper-host>/api/mcp`
(not a WebSocket). On a public deployment, both the protected resource
URL (`MCP_PUBLIC_RESOURCE_URL`) and the OAuth authorization server
issuer (`MCP_OAUTH_ISSUER`) are `https://<your-snapper-host>/api/mcp`
(with no trailing slash).

Snapper acts as an **OAuth 2.1** authorization server (`S256` PKCE only;
confidential clients using `client_secret_basic` or
`client_secret_post`) with RFC 9728 protected-resource discovery,
RFC 8414 authorization-server discovery, RFC 9207 `iss` responses, and
RFC 7009 revocation. **Dynamic client registration is disabled by
design:** `/api/mcp/register` always returns `404`, and setting
`MCP_OAUTH_DCR_ENABLED=true` fails startup. Operators pre-register each
web assistant with `snapper mcp-oauth provision-client`. See
[MCP OAuth Authorization Server](api.md#mcp-oauth-authorization-server)
for the HTTP and consent API details.

### Scopes and exposed tools

Default web OAuth connectors remain **read-only** (`snapper.read` and
`offline_access`). The global kill-switch `MCP_CHATGPT_READ_ONLY` defaults to
`true`: while `true`, discovery advertises only `snapper.read` and
`offline_access`, and provisioning, consent, token issuance, and token
verification refuse every write scope. With `MCP_CHATGPT_READ_ONLY=false`,
operators can opt a specific client (for example the owner's ChatGPT connector)
in to any combination of the closed 8-scope catalog: `snapper.read` (required),
`offline_access`, `snapper.account.read`, `snapper.propose`, `snapper.trade`,
`snapper.futures`,
`snapper.review.write`, and `snapper.research.write`. Discovery then advertises
all 8 scopes, while `/authorize` applies RFC 6749 §3.3 narrowing against each
client's registered `allowed_scopes` so existing read-only clients keep their
exact read-only grant. Flipping `MCP_CHATGPT_READ_ONLY` back to `true` and
restarting/reloading serving processes (bootstrap settings are cached at app
construction) immediately rejects write-scoped requests, grants, and
already-minted tokens.
Every OAuth tool call intersects the granted OAuth scopes (`TOOL_OAUTH_SCOPES`
in `src/snapper/mcp/oauth/scopes.py`) with the bound `ai_delegate`'s effective
Snapper permissions (`MCP_TOOL_VISIBILITY_POLICY` in
`src/snapper/mcp/tool_catalog.py`).

| Tool | Permission | Read-only data returned |
| ---- | ---------- | ----------------------- |
| `list_instruments` | `read:market_data` | Sorted native symbols for an exchange |
| `get_order_instrument` | `read:market_data` | Catalog UUID, sizing rules, and order constraints |
| `get_ohlcv` | `read:market_data` | Historical or latest OHLCV candles (`1m`, `5m`, `15m`, `1h`, `4h`, `1d`) |
| `list_positions` | `read:positions` | Active positions across accessible wallets |
| `get_position_cycle` | `read:positions` | Open-to-close audit trail for a position cycle |
| `list_orders` | `read:orders` | Paged order history across accessible wallets |
| `list_futures_keeper_rounds` | `read:orders` | Read-only futures loop rounds across the wallets of `list_orders`; not cancelable |
| `get_order_status` | `read:orders` | Single-order state and execution history |
| `list_recent_signals` | `read:signals` | Strategy signals fired after a UTC `since` timestamp |
| `list_ai_reviews` | `read:signals` | Finished AI reviews that `get_ai_review_aftermath` would open, without prompt and signal |
| `get_ai_review_aftermath` | `read:signals` | Terminal CONSULT review aftermath (requires an active scope grant for that wallet and instrument) |
| `get_latest_research` | `read:market_views` | Latest eligible market-view artifact and citations |
| `list_market_views` | `read:market_views` | Newest market views with status, times and sources, also those that are no longer valid |
| `get_market_view` | `read:market_views` | One complete market view by its ID, with its status |
| `list_research_rounds` | `read:market_views` | Newest research rounds and what became of them |
| `market_data_health` | `read:system_status` | Persisted per-feed health (`healthy`, `stale`, `unknown`) plus live trade-candle build delay (`candle_build_lag`) |

State-changing and decision tools appear only when the client is registered
with the matching scope and the owner explicitly approves it on the consent
page: `snapper.propose` (`propose_order`, `list_order_proposals`,
`withdraw_order_proposal`), `snapper.trade` (`submit_manual_order`,
`cancel_order` — places and cancels orders directly without web confirmation;
live wallets stay blocked while `halted` or without a `user_trading_caps` row),
`snapper.futures` (`get_futures_keeper`, `start_futures_test`,
`end_futures_test` — played only, nothing is sent to Kraken),
`snapper.review.write` (`submit_ai_review_decision`, `list_pending_ai_reviews`),
and `snapper.research.write` (`submit_market_view`,
`list_pending_research_rounds`). `list_venue_account_states`,
`get_wallet_overview` and `preview_order` require
`snapper.account.read` to run. See [Available tools](#available-tools) for argument
contracts and response envelopes.

### Account data for a web assistant

Balances, margin, P&L, limits and refused orders need the scope
`snapper.account.read` and the permission `read:account_state`. The role
`ai_delegate` doesn't grant that permission. Only an OAuth login holds it, and
only after all three of these steps:

1. **Register a client that may ask for it:**

    ```bash
    snapper mcp-oauth provision-client \
        --name "ChatGPT" \
        --redirect-uri "<exact-redirect-uri-from-assistant>" \
        --scope snapper.read --scope offline_access --scope snapper.account.read
    ```

2. **Let the assistant ask for it.** With `MCP_CHATGPT_READ_ONLY=false`,
    discovery lists all 8 valid scopes, and `/authorize` narrows requested
    valid scopes down to the client's registered `allowed_scopes`
    (RFC 6749 §3.3). With `MCP_CHATGPT_READ_ONLY=true` (default), enter the
    three read scopes in the assistant's OAuth settings.
3. **Approve it on the consent page.** Your own login needs
    `read:account_state` too.

To widen an existing client, update its allowlist with
`snapper mcp-oauth set-client-scopes` (see [CLI reference](cli.md)).
Only write scopes require turning off `MCP_CHATGPT_READ_ONLY` for this change.
Check which scopes the assistant requests on the Snapper consent page.
Approve only the intended scopes and then refresh the tool list. An existing
ChatGPT registration may still request only `snapper.read offline_access`
after reconnecting and refreshing tools. Ordinary reads continue to work.
Account access requires a new grant that includes `snapper.account.read`.

Personal access tokens and sessions of `ai_delegate`, and the agents for
reviews and research, don't get it. The scope gives no right to trade. Revoke
the grant to take it back.

### Account tool discovery pilot

The pilot is off by default. On an isolated server with
`MCP_CHATGPT_READ_ONLY=false`, set `MCP_OAUTH_ACCOUNT_DISCOVERY_CLIENT_ID`
to the exact identifier of one test registration and restart the API.
Keep that client's allowlist limited to `snapper.read`, `offline_access` and
`snapper.account.read`. Start with a grant for ordinary reads and offline access.
Leave the setting empty on other deployments. Never use a client secret here.

When the owner and delegate are eligible and the token has all ordinary read
permissions, `tools/list` can show three more descriptions for this client.
They cover `get_wallet_overview`, `list_venue_account_states` and `preview_order`.
Both `securitySchemes` and `_meta.securitySchemes` specify the required scopes.
A call without account scope returns `insufficient_scope` with a
`_meta["mcp/www_authenticate"]` challenge before accessing account data.

Check whether the assistant offers a new consent prompt. It may keep its old
request even after a refresh. Declining leaves the old grant usable. Confirm
the new scope on the consent page and verify the resulting grant before
relying on account access. No write tool is included in this pilot.
Clear the setting and restart the API to stop the preview. Revoke an approved
grant separately to withdraw access.

### Who sees the history

`list_ai_reviews`, `list_market_views`, `get_market_view`,
`list_research_rounds`, `get_wallet_overview` and `preview_order` remain hidden
from standalone review and research PAT agents (`submit:ai_review_decision` or
`submit:market_view`), so those agents keep the tools of their own job. An
owner-consented MCP OAuth login (`MCPOAuthAccessTokenClaims`) is exempt from
that agent restriction, so a full-scope ChatGPT OAuth grant sees all 27 catalog
tools while still requiring each tool's underlying permission and OAuth scope.

### Operator prerequisites

1. **Run `snapper db-upgrade`** to bring the schema to the current head
    before provisioning clients or enabling OAuth.
2. **Expose Snapper over HTTPS** at `https://<your-snapper-host>/api/mcp`.
    Client provisioning requires HTTPS redirect URIs (HTTP is accepted
    only for loopback hosts `localhost`, `127.0.0.1`, and `[::1]`).
3. **Enable OAuth in `.env`** and restart the API server (leave
    `MCP_OAUTH_DCR_ENABLED=false`; setting it to `true` fails startup).
4. **Keep `ai_integration_enabled` enabled** in the database settings
    (defaults to `true`; see [Feature flag](#feature-flag)).
5. **Sign in with `manage:ai_integration`** when approving consent. The
    consent page (`/oauth/authorize`) requires an active Snapper browser
    cookie session belonging to a user with `manage:ai_integration` (such
    as `operator` or `admin`) and an accessible operator membership.
6. **Pre-register one confidential client per assistant** after copying
    the exact callback / redirect URI shown in the assistant's connector
    settings rather than guessing it (Snapper compares redirect URIs
    verbatim without normalization).

Required `.env` variables:

```bash
MCP_OAUTH_ENABLED=true
MCP_PUBLIC_RESOURCE_URL=https://<your-snapper-host>/api/mcp
MCP_OAUTH_ISSUER=https://<your-snapper-host>/api/mcp
```

Optional token and artifact lifetimes default to
`MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS=900` (15 minutes),
`MCP_OAUTH_REFRESH_TOKEN_TTL_DAYS=90` (90 days),
`MCP_OAUTH_CODE_TTL_SECONDS=120`, and
`MCP_OAUTH_REQUEST_TTL_SECONDS=300`.

Provision a confidential client per assistant:

```bash
snapper mcp-oauth provision-client \
    --name "Claude.ai" \
    --redirect-uri "<exact-redirect-uri-from-assistant>"
```

Save the printed `client_id` and `client_secret` immediately; the raw
secret is shown once and stored only as a bcrypt hash. See
[`mcp-oauth provision-client`](cli.md#mcp-oauth-provision-client) for
`--auth-method` (`client_secret_basic` default, or `client_secret_post`)
and `--scope` flags.

### Retiring a client

To retire an assistant or respond to a suspected credential leak, identify the
client, check the dry run and then deactivate that client.

```bash
snapper mcp-oauth list-clients
snapper mcp-oauth deactivate-client --client-id <client-id> --operator <name> --dry-run
snapper mcp-oauth deactivate-client --client-id <client-id> --operator <name> \
    --expected-digest <plan-digest>
```

The dry run prints the `plan_digest` for the last command. If the client gets a
new grant in the meantime, the command refuses and you check a new dry run.
Run both commands against the same database.

The list shows each client's live grants and when it last received a token,
which helps to find the unused ones. Deactivation revokes all grants and
refresh tokens of that client, and its access tokens stop working at once.
Other assistants stay connected. To reconnect the retired assistant, provision
a new client. See
[`mcp-oauth deactivate-client`](cli.md#mcp-oauth-deactivate-client).

### Connecting Claude.ai and ChatGPT

Exact buttons, fields and step order vary by assistant, plan, locale and
UI version. The general flow is below; for what production UAT observed
in Claude.ai and ChatGPT, see their notes after the list:

1. Open the assistant's connectors or apps settings and start creating a
    custom remote MCP connector or app.
2. Copy the OAuth callback / redirect URI shown by the assistant and
    ensure a dedicated Snapper OAuth client is provisioned for that exact
    URI (one client per assistant).
3. Set the MCP server URL to `https://<your-snapper-host>/api/mcp` and,
    where the assistant offers a choice, select OAuth authentication.
4. Enter the `client_id` and `client_secret` from `provision-client` in
    the assistant's OAuth client fields (often under advanced or OAuth
    settings).
5. Save and connect. Your browser opens Snapper's consent page
    (`/oauth/authorize`). Sign in if prompted, check the client name,
    requested scopes (`snapper.read` and optionally `offline_access` and
    `snapper.account.read`),
    and resource URL, choose the operator binding, and approve. If the
    assistant didn't ask for `offline_access`, the page lets you choose
    between a short connection and one that stays.

Assistant-specific notes:

- **Claude.ai** — Connector settings live under the sidebar's
    **Plugins** page (`/settings/connectors` redirects there), and
    active connectors are listed under **Your plugins**. UI labels,
    navigation paths, and dialog steps may change across plans and
    releases; production UAT observed the following flow:

    - **Opening the dialog:** **Add** opens a menu, and **Add custom
        connector** opens a dialog titled "Add custom connector, Step 1
        of 2".
    - **Step 1 of 2:** Has exactly two required fields — **Name**
        ("Shown in the connectors list") and **MCP server URL** ("The
        HTTPS address where the server accepts MCP requests", set to
        `https://<your-snapper-host>/api/mcp`) — then **Continue**. Step
        1 has no authentication choice.
    - **Step 2 of 2 (not verified):** Step 2 was not observed during
        UAT. OAuth client fields (client ID and client secret) are
        expected there, but that step and its labels are **not
        verified**.
    - **One connector per URL per organization:** If the URL is already
        used by another connector in the same Claude.ai organization,
        Step 1 shows "A connector with this URL already exists in your
        organization. Use the existing connector instead of adding it
        again." and **Continue** stays disabled. Reuse or edit the
        existing connector. Whether a different Claude.ai organization
        can hold a second, separately provisioned client was not
        verified.
    - **Active connector and live calls:** An existing connector shows
        in the list as `<Name> / Custom connector / <host>`. Live
        read-only tool calls through it worked in UAT (`get_ohlcv`,
        `list_positions`), returning data from your accessible markets
        and wallets.

- **ChatGPT** — Connected apps are managed in Settings under
    **Plugins** (`/settings/plugins-settings`; `#settings/Connectors`
    redirects there). UI labels, navigation paths, and dialog steps
    vary across plans, locales, and releases (production UAT observed a
    localized ChatGPT web UI, so exact English labels may differ).
    Production UAT observed the following on an installed custom MCP
    app:

    - **Plugins list:** `/settings/plugins-settings` lists installed
        plugins, each with its permission level, alongside a button to
        browse the catalog.
    - **Installed plugin settings:** An installed custom MCP app appears
        as a plugin whose settings page shows:

        - an uninstall option;
        - a per-plugin permissions setting controlling when ChatGPT asks
            before using tools;
        - a connected-accounts section with a button to connect another
            account;
        - an information block showing connected date, developer, plugin
            version, URL `https://<your-snapper-host>/api/mcp`,
            supported auth methods (`OAuth`), auth method used
            (`OAuth`), and verification status (`DEVELOPMENT`);
        - app-management controls to edit the app name and description,
            a **Refresh tools** control (described in the UI as loading the
            latest tools from the app's MCP server), and delete the app.

    - **Launching a chat and live calls:** The plugin's detail page has
        a button to open a new chat with the plugin attached. A live
        read-only tool call worked in UAT: asking in chat for `get_ohlcv`
        on `kraken` `BTC-EUR` `1h` returned the canonical envelope
        (`success: true`, `"Returned 2 candles."`).
    - **Creating a new custom app (not verified):** How a new custom app
        or connector is created — enabling developer mode if required,
        opening the create dialog, reading the displayed callback /
        redirect URI, configuring a custom app or connector at
        `https://<your-snapper-host>/api/mcp` with OAuth authentication
        and its dedicated provisioned client (`client_id` and
        `client_secret`; provision with
        `--auth-method client_secret_post` if your client sends
        credentials in the form body instead of HTTP Basic auth), and
        completing the browser consent redirect — was **not verified**
        in this UAT; UI labels, navigation paths, and fields vary.
    - **Refreshing tools after a deploy:** After a Snapper deploy that
        changes the MCP tool list, the plugin's **Refresh tools** control is
        the intended way to reload the tool list. UAT saw the control but did
        not use it, so its effect after a deploy is **not verified**.

### Gemini status

**Gemini web** (`gemini.google.com`) currently presents only a curated
catalog on its Connectors page, with no option to add a custom remote
MCP server. Gemini users who want Snapper access should use **Gemini
CLI** or another MCP-capable local client authenticated with an AI
delegate Bearer token — see
[Creating an AI delegate](#creating-an-ai-delegate) and
[Client configuration examples](#client-configuration-examples) above.
(Note that `snapper-mcp integrate` wires the seven CLIs listed there;
other MCP-capable CLIs such as Gemini CLI configure a delegate Bearer
token or bridge entry directly.)

### Reviewing and revoking access

- **Assistant disconnect (RFC 7009)** — Disconnecting the connector in
    Claude.ai or ChatGPT (or calling `POST /api/mcp/revoke` as the
    authenticated client) with either a live access token or refresh
    token revokes the entire `oauth_grants` row and all attached refresh
    families immediately.
- **Delegate inventory and kill switch** — Every approved OAuth grant
    binds an `ai_delegate` user visible in Snapper's AI Integration page
    and via `GET /api/ai-delegates` (scoped by your integration or read
    permissions; see [Creating an AI delegate](#creating-an-ai-delegate)).
    Deactivating that delegate via
    `POST /api/ai-delegates/{delegate_public_id}/deactivate` (see
    [Kill switch + deactivation](#kill-switch--deactivation) and
    [Inventory-based revocation](#inventory-based-revocation)),
    deactivating or deleting the grant owner, or detaching the owner
    from the bound operator desk atomically revokes the matching
    `oauth_grants` row and all of its refresh tokens. Because `/api/mcp`
    re-verifies the grant live without caching on every request, access
    stops on the next call — and reactivating the user or re-attaching
    the desk does not restore a revoked grant.

### Troubleshooting

- **`404` on OAuth discovery or `/api/mcp/authorize`, `/api/mcp/token`,
    `/api/mcp/revoke`, `/api/mcp-oauth/consent*`** —
    `MCP_OAUTH_ENABLED` is `false` (default). Set
    `MCP_OAUTH_ENABLED=true` and restart the API server. Note that
    `/api/mcp/register` and `/.well-known/openid-configuration*` always
    return `404` by design.
- **`400` directly from `/api/mcp/authorize` (no redirect)** — Unknown
    `client_id`, a `redirect_uri` that does not match a registered URI
    byte-for-byte, omitted `redirect_uri` when multiple URIs are
    registered, or a repeated query parameter. Copy the exact callback
    URL from the assistant and provision with that exact
    `--redirect-uri`.
- **`invalid_target`** — The `resource` parameter does not match
    `MCP_PUBLIC_RESOURCE_URL` exactly (for example, a trailing slash
    `/api/mcp/`, mismatched host, or missing `resource` on token
    exchange/refresh). Keep `MCP_PUBLIC_RESOURCE_URL`,
    `MCP_OAUTH_ISSUER`, and the assistant URL identical with no trailing
    slash.
- **`invalid_scope`** — `scope` was omitted, empty, unknown, contained only
    `offline_access` or `snapper.account.read` without `snapper.read`, or
    requested write scopes while `MCP_CHATGPT_READ_ONLY=true` (or when
    RFC 6749 §3.3 narrowing against the client's registered `--scope` options
    under `MCP_CHATGPT_READ_ONLY=false` dropped `snapper.read`).
- **The connection ends after 15 minutes** — The assistant left out
    `offline_access` when it asked for access. ChatGPT has done this when an
    existing app was connected again. Without that scope the server issues no
    refresh token, so the connection ends with its first access token
    (`MCP_OAUTH_ACCESS_TOKEN_TTL_SECONDS`). Connect it again and choose
    **Allow and stay connected** on the consent page. The page offers this
    only if the client was registered with `--scope offline_access`. If a
    client later refreshes without `offline_access`, the connection ends too,
    and the server log says so.
- **Connected, but no tools appear or tool calls fail** — Check that
    `ai_integration_enabled` is `true` (when `false`, metadata still
    returns `200`, while `/api/mcp` returns `503 feature_disabled`,
    `/api/mcp/authorize` redirects with `temporarily_unavailable`, and
    `/api/mcp/token` returns `503 temporarily_unavailable`; see
    [Feature flag](#feature-flag)). Also verify the approving owner is
    active, retains `manage:ai_integration`, and holds an operator
    membership with active wallet/instrument scope grants. A
    `405 method_not_allowed` on `GET /api/mcp` is expected: Snapper
    disables standalone SSE `GET` streams so proxies do not stall `POST`
    calls.
- **`401` after token rotation, secret change, or `MASTER_PASSWORD`
    rotation** — `401 invalid_client` on `/api/mcp/token` or
    `/api/mcp/revoke` indicates mismatched client credentials, wrong
    auth method (`client_secret_basic` vs `client_secret_post`), or
    sending both Basic and form credentials; provision a new client and
    update the assistant because secrets cannot be recovered or rotated
    in place. `401 invalid_token` on `/api/mcp` indicates an expired
    access token, a revoked grant (including refresh replay), or a
    `MASTER_PASSWORD` rotation; disconnect and re-authorize.
- **Consent errors (`403 consent_access_denied`,
    `409 grant_replacement_required`)** — `403` means the browser user
    lacks `manage:ai_integration`, lacks the selected operator
    membership, or hit the 5-active-delegate cap (deactivate an unused
    delegate first). `409` means an active grant exists for the same
    `(owner, operator, client_id)` with a different resource or scope
    set; confirm replacement or revoke the prior delegate first.
- **Claude.ai duplicate URL ("A connector with this URL already exists
    in your organization. Use the existing connector instead of adding
    it again.")** — In Claude.ai, Step 1 disables **Continue** when
    another connector in the same organization already uses
    `https://<your-snapper-host>/api/mcp` (an organization can have only
    one connector per MCP URL). Reuse or edit the existing connector.
    Using a different organization for a second client was not
    verified.

### Security notes

- **Secrets are shown once:** `client_secret` is stored only as a
    bcrypt hash and cannot be re-displayed after `provision-client`.
- **One client per assistant:** Provision separate credentials for
    Claude.ai and ChatGPT so each has its own callback URI, consent
    label, and revocation boundary.
- **Refresh replay revokes the grant:** Reusing a consumed refresh token
    revokes the entire `oauth_grants` row and every refresh family attached
    to it (`invalid_grant`), requiring re-consent. During the first 30 seconds
    after a rotation, while the new token is still unused, a repeat is only
    refused with `503 temporarily_unavailable` and `Retry-After`. It gets no
    tokens and revokes nothing, because several sessions of one app can
    refresh at the same moment, for example after a restart. In both cases
    the server logs a warning with the app name and the grant ID, never a
    token. If two transactions conflict in the database, the exchange starts
    over once. After a second conflict the app gets
    `503 temporarily_unavailable` with `Retry-After`, and its token stays
    valid.
- **Live checks and log redaction:** Every `/api/mcp` call verifies the
    client, grant, owner, operator, delegate, and scopes live without
    caching; OAuth responses set `Cache-Control: no-store`,
    `Pragma: no-cache`, and `Referrer-Policy: no-referrer`, and omit
    sensitive credentials from control-table payloads and server logs.

---

## Related reading

- `docs/architecture.md` — repository + SCD2 + bus layering.
- `docs/operations.md` — multi-instance trade coordinator and
    static-hash shard partitioning.
- `docs/api.md` — full REST surface.

## Subscription telemetry

Agents can report model, effort, and rate-limit observations with their existing
review or research bearer token. Submit a report to
`POST /api/ai-reviews/agent-usage` after answering and every 15 minutes while
running. The server derives the reporting identity from the token. Reuse
`report_public_id` when retrying the same reading. If a provider read fails,
send an empty `windows` array for that observation so an earlier reading from
the agent no longer supplies current quota.

The private delegate control listener on port `8300` forwards only the exact
telemetry `POST`. The Snapper server still authenticates the bearer and checks
its reporting capability. Send telemetry in the authenticated JSON body.

```json
{
  "report_public_id": "018ef404-1234-7000-8000-000000000001",
  "observed_at": "2026-12-29T00:00:00Z",
  "provider": "codex",
  "limit_id": "codex",
  "pool_id": "d02c0c81af3e51a6",
  "model": "gpt-6-luna",
  "effort": "low",
  "windows": [
    {
      "duration_minutes": 300,
      "used_percent": 60,
      "resets_at": "2026-12-29T05:00:00Z"
    }
  ]
}
```

Derive the opaque pool ID on the agent machine. Encode the three strings
`[provider, accountId, limitId]` as compact UTF-8 JSON with no insignificant
whitespace, using the same normalized provider sent in the report. Use the
first 16 lowercase hex characters of the SHA-256 digest. Send `null` if the
account ID is unavailable. Leave raw account identifiers and balances on the
agent machine. The audit record keeps the outcome of the reporting request.
Snapper omits the body, route query strings, and exception details from its
request logs. The public Caddy listener skips access logs for telemetry
routes. Responses carry `Cache-Control: no-store`.

`GET /api/ai-reviews/agent-usage` requires global AI integration read access.
It groups known shared subscriptions once and reports each agent's model,
effort, and last reported waiting-signal count separately. Used and free
percentages describe the pool. The server reads persisted reports. Missing,
expired, and stale windows have status `unknown`. A window becomes stale
after 30 minutes. The overview has status `unknown` when no window is current,
including before the first report. Clients can show unknown for agents absent
from the response. Forecasts need at least two days of observations and skip
reset transitions. The server publishes a hint and leaves model selection to
the operator.

A reviewer may include `answer_public_id` for a terminal review they resolved.
The server verifies the responding delegate and records the actual answer time.
`answered_at` is the recorded completion time and `observed_at` is the time
the agent read its quota after answering.
`GET /api/ai-reviews/agent-usage/answers/{role}/{answer_public_id}` returns
`unknown` when the answer has no verified telemetry. Research agents can report
their subscription periodically. Research answer linkage and per-answer cost
remain unavailable until the server can verify their inputs.
