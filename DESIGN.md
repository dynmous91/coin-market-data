# System Design — Client Real-Time Multi-Exchange Market Data

| Item | Details |
| --- | --- |
| Inputs | [REQUIREMENTS.md](REQUIREMENTS.md), [ANALYSIS.md](ANALYSIS.md) |
| Status | Draft for review. Numbers are **proposed targets** or **estimates** unless marked measured. Nothing has been built or measured yet. |
| Date | 2026-12-17 |
| Revision | Revision 2: shared-nothing Rust nodes with Server-Sent Events. Replaces revision 1 (ingest service + Redis + WebSocket gateways, commit `cdef680`). Revision 1 is kept as the scale-out path in [Alternative Approaches](#alternative-approaches). |
| Open decisions | OD-1 … OD-7 in [ANALYSIS.md § Conclusion](ANALYSIS.md#open-decisions). This design uses their recommended defaults. |

## Design Objectives

1. **Truthful freshness.** A quotation is shown as `current` only when Client has continuous, live evidence from its exchange. This invariant matters more than raw speed (NFR-02).
2. **Fast enough to follow the market.** Changes reach customers at p95 ≤ 1 s after Client receives them (proposed).
3. **Failure isolation.** One exchange, one exchange connection, one node, or one slow customer cannot degrade the others.
4. **Cost that scales with customers, not trades.** Upstream trade bursts are absorbed. Customers receive small, conflated updates at a bounded cadence.
5. **Fewest moving parts.** One stateless-to-operate service, no shared data store, all state rebuilt from the exchanges in seconds.

### Requirement traceability

| Requirement | Design response | Verified by |
| --- | --- | --- |
| FR-01 aggregation (9 markets, config-driven) | Exchange adapters + market config ([Domain Model](#market-identifiers)) | Contract canary, AC-01 |
| FR-02 unified quotation fields | Quote object ([API Design](#quote-object-snapshot-form)) | AC-01 |
| FR-03 live updates + snapshot on connect | SSE stream: `snapshot` then conflated `update` events | AC-01, AC-02, AC-07 |
| FR-04 currency normalisation | Reference rate and conversion ([Domain Model](#reference-rate-and-conversion-fr-04)) | AC-03a/b |
| FR-05 comparison | `comparison` block over `current` members only | AC-03a |
| FR-06 freshness statuses | Status state machine evaluated by each node's state task on its monotonic clock | AC-04, AC-09, property tests |
| FR-07 exchange availability and isolation | Per-exchange status; independent, supervised adapter tasks; two connections per exchange | AC-04 |
| FR-08 recovery | Continuity checks, offset recover, REST reconcile, make-before-break, staggered redundant connections | AC-05, AC-05b, AC-06 |
| FR-09 operational visibility | Per-node metrics with fleet aggregation, ops API, status-event log ([Observability](#observability)) | AC-08 |

## Proposed Solution

**One Rust service, the market node, deployed as 3 identical, independent instances behind a load balancer.** Nodes share nothing and never talk to each other. Each node:

1. **Ingests every exchange itself.** One adapter per exchange (Indodax, Binance, Tokocrypto). Each adapter keeps **two redundant WebSocket connections** with staggered lifetimes, detects gaps, and reconciles over REST. Duplicate updates from the two connections are discarded by source version.
2. **Owns the market state in memory.** A single state task holds the latest quote, status, and reason for every market. It evaluates freshness every second on the node's **monotonic clock** and computes the USDT/IDR reference rate and converted values.
3. **Streams to its own customers over SSE.** On connect, a customer receives a full `snapshot`, then compact `update` events, at most one per 500 ms, containing only changed fields. Each update is encoded once and the same bytes are shared by all of the node's connections.
4. **Serves REST and operator endpoints:** the REST snapshot, plus an operator API on an internal port.

Freshness and availability are first-class data, not UI decoration. Every quote, exchange, and reference rate carries a `status` and a `reason`, delivered on the same stream as prices.

Prices across nodes converge because every node applies the same source versions. Nodes may disagree on a **status** for a few seconds while an exchange degrades, because each judges liveness independently. A customer only ever sees one node per connection, so their own view is consistent. A reconnect to another node always starts from a fresh snapshot.

## Architecture Overview

### System Context Diagram

```mermaid
flowchart LR
    cust["Customer<br/>(mobile / web app)"]
    ops["Client operator"]
    subgraph CJ["Market Data Platform"]
        sys["Market data platform"]
    end
    idx["Indodax<br/>WS + REST"]
    bnb["Binance<br/>WS + REST"]
    tko["Tokocrypto<br/>WS + REST"]
    idp["Client identity<br/>(existing, assumed A-4)"]

    idx -- public trades, tickers --> sys
    bnb -- public trades, tickers --> sys
    tko -- public trades, tickers --> sys
    cust -- open stream / snapshot --> sys
    sys -- live quotes + status (SSE) --> cust
    sys -- validate token --> idp
    ops -- dashboards, ops API, alerts --> sys
```

### Container Diagram

```mermaid
flowchart TB
    subgraph edge["Edge"]
        waf["WAF + TLS load balancer<br/>HTTP/2, streaming responses, no buffering"]
    end
    subgraph az1["Availability zone A"]
        n1["Market node 1<br/>Rust · ingest + state + SSE"]
        n3["Market node 3<br/>Rust · ingest + state + SSE"]
        nat1["NAT · egress IP A"]
    end
    subgraph az2["Availability zone B"]
        n2["Market node 2<br/>Rust · ingest + state + SSE"]
        nat2["NAT · egress IP B"]
    end
    subgraph obs["Observability"]
        tel["Metrics · logs · traces<br/>(OpenTelemetry), fleet dashboards"]
    end
    ex["Exchanges<br/>Indodax · Binance · Tokocrypto"]

    waf --> n1
    waf --> n2
    waf --> n3
    n1 --> nat1
    n3 --> nat1
    n2 --> nat2
    nat1 <-->|"2 WS per exchange per node + REST"| ex
    nat2 <-->|"2 WS per exchange per node + REST"| ex
    n1 --> tel
    n2 --> tel
    n3 --> tel
```

There are no arrows between nodes, and there is no shared store. This is the property the design relies on.

### Component Diagram (inside one market node)

```mermaid
flowchart LR
    subgraph ING["Ingest"]
        direction TB
        A1["Indodax adapter<br/>2 conns, offset recovery, client ping"]
        A2["Binance adapter<br/>2 conns, trade id + ticker L check,<br/>make-before-break 24 h"]
        A3["Tokocrypto adapter<br/>2 conns, Binance-compatible,<br/>miniTicker check"]
        R["Reconciler<br/>REST last trade, rate budget"]
        N["Normaliser<br/>symbol map, decimal parse, validation"]
        A1 & A2 & A3 --> N
        A1 & A2 & A3 --> R --> N
    end
    subgraph ST["State"]
        S["State task (single owner)<br/>dedupe by version, freshness every 1 s,<br/>reference rate, conversions"]
        V["watch: Arc MarketView<br/>versioned"]
        L["Status-event ring buffer<br/>+ structured log"]
        S --> V
        S --> L
    end
    subgraph OUT["Delivery"]
        C["Conflation task<br/>500 ms, encode once to Bytes"]
        B["broadcast: Frame"]
        H["SSE connection tasks<br/>auth, filter, write timeout"]
        API["REST snapshot · ops API"]
        C --> B --> H
    end
    N --> S
    V --> C
    V --> H
    V --> API
    L --> API
```

### Sequence Diagram — customer connect and normal update

```mermaid
sequenceDiagram
    autonumber
    participant X as Binance WS
    participant A as Binance adapter (conn 1 and 2)
    participant S as State task
    participant D as Conflation task
    participant C as Customer (SSE)

    C->>D: GET /v1/stream?markets=*&convert=IDR (Bearer or session cookie)
    D-->>C: 200 text/event-stream, event snapshot (seq=1)
    X-->>A: trade s=BTCIDR t=9001 p=1502000000 (conn 1)
    X-->>A: same trade t=9001 (conn 2)
    A->>S: quote binance:BTC-IDR v=9001
    A->>S: quote binance:BTC-IDR v=9001
    Note over S: second copy has v ≤ stored, dropped
    S-->>D: watch updated (view version +1)
    Note over D: tick, at most 500 ms later
    D-->>C: event update (seq=2, binance:BTC-IDR p, v, t)
```

### Sequence Diagram — disruption, detection, and recovery (AC-04, AC-05, AC-06)

```mermaid
sequenceDiagram
    autonumber
    participant X as Indodax WS
    participant A as Indodax adapter (2 conns)
    participant S as State task
    participant C as Customer (SSE)

    X--xA: both connections go silent
    Note over A,S: no liveness evidence on either connection
    S->>S: 1 s evaluation, monotonic clock
    Note over S: after 5 s → stale (reason feed_silent)
    S-->>C: event update (indodax markets stale, last price and time kept)
    Note over S: 30 s since last evidence → unavailable
    S-->>C: event update (status unavailable)
    A->>X: reconnect (exp. backoff + jitter, cap 15 s)
    X-->>A: subscribe ok (offset), first messages
    A->>X: REST /api/trades/btcidr (reconcile latest)
    A->>S: quote (max version) + synced
    S-->>C: event update (status current, reason recovered, new timestamps)
```

### Data Flow Diagram

```mermaid
flowchart LR
    raw["Raw exchange messages<br/>(venue formats, seconds/ms time)"]
    norm["Normalised Quote<br/>exchange, base, quote, price_type,<br/>price decimal, source_time, version"]
    merge["State task merge<br/>dedupe by version, monotonic"]
    state["Market view<br/>quote + status + reason"]
    rate["Reference USDT/IDR<br/>median of current independent sources"]
    conv["Converted values<br/>for USDT-quoted markets"]
    frame["SSE update<br/>compact delta, seq"]
    evt["Status events<br/>ring buffer + log store (90 d)"]

    raw --> norm --> merge --> state
    state --> rate --> conv
    state --> frame
    conv --> frame
    merge --> evt
```

Data rules applied along the flow:

- Prices are parsed from exchange strings directly into exact decimals and transmitted as **strings**. They never pass through floating point.
- `source_time` keeps its original precision (Indodax: seconds). `received_at` is the node's wall-clock time when the message arrived. Wall-clock time is used for **display only**. All freshness decisions use the node's monotonic clock (`Instant`), so a wall-clock step cannot make a stale price look current.
- Normalisation rejects non-positive prices, unknown symbols, and schema violations. A rejection increments a metric, is logged, and does **not** advance the market's version.
- Converted values are derived. They never overwrite the original quotation.

### Entity Relationship Diagram

Logical model held in memory by each node. Nothing is persisted except status events, which go to the log store.

```mermaid
erDiagram
    EXCHANGE ||--o{ MARKET : lists
    EXCHANGE ||--|{ FEED_CONNECTION : "keeps 2"
    MARKET ||--o| QUOTE : "has latest"
    EXCHANGE ||--|| FEED_STATUS : "has"
    QUOTE ||--o| CONVERTED_VALUE : "may derive"
    REFERENCE_RATE ||--o{ CONVERTED_VALUE : "used by"
    MARKET ||--o{ STATUS_EVENT : "records"
    EXCHANGE ||--o{ STATUS_EVENT : "records"

    EXCHANGE {
        string id PK "indodax, binance, tokocrypto"
        string name
        bool enabled
    }
    FEED_CONNECTION {
        string id PK "binance-1, binance-2"
        string exchange_id FK
        string state "connecting, syncing, synced, cooldown"
        instant last_evidence_at
        timestamp opened_at
        timestamp planned_rollover_at
    }
    MARKET {
        string id PK "binance:BTC-IDR"
        string exchange_id FK
        string base
        string quote
        string venue_symbol "BTCIDR, btcidr, BTC_IDR"
        bool enabled
    }
    QUOTE {
        string market_id PK
        string price_type "last_trade"
        decimal price
        int64 version "source trade id or sequence"
        timestamp source_time
        timestamp received_at
        string status
        string reason
        timestamp last_trade_at
    }
    FEED_STATUS {
        string exchange_id PK
        string status
        string reason
        int synced_connections
        timestamp status_since
    }
    REFERENCE_RATE {
        string id PK "USDT-IDR"
        decimal value
        string method "median"
        json inputs "market ids and prices"
        timestamp computed_at
        string status
    }
    CONVERTED_VALUE {
        string market_id PK
        string currency "IDR"
        decimal value
        string rate_id FK
        timestamp rate_time
        string status
    }
    STATUS_EVENT {
        string id PK "node id + sequence"
        string node_id
        string scope "market, exchange, rate, connection"
        string scope_id
        string from_status
        string to_status
        string reason
        timestamp at
    }
```

## Domain Model

### Market identifiers

Canonical id: `<exchange>:<BASE>-<QUOTE>`, for example `binance:BTC-IDR`. The adapter maps it to the venue symbol through configuration:

| Canonical | Indodax | Binance | Tokocrypto |
| --- | --- | --- | --- |
| `*:BTC-IDR` | `btcidr` | `BTCIDR` / `btcidr@…` | `BTC_IDR` / `btcidr@…` |
| `*:BTC-USDT` | `btcusdt` | `BTCUSDT` | `BTC_USDT` |
| `*:USDT-IDR` | `usdtidr` | `USDTIDR` | `USDT_IDR` |

### Quote status state machine (FR-06, FR-08)

Customer-facing status has exactly three values. The `reason` field carries the detail.

```mermaid
stateDiagram-v2
    [*] --> unavailable: node start (reason=initializing)
    unavailable --> current: a connection is synced (first confirmed quote + liveness)
    current --> stale: no synced connection with evidence in last 5 s<br/>(feed_silent, gap_detected, disconnected)
    stale --> current: resync complete (recovered)
    stale --> unavailable: 30 s since last evidence<br/>or market halted / delisted (market_halted)
    unavailable --> current: resync complete (recovered)
    current --> unavailable: market halted / disabled by config
```

Definitions (proposed thresholds, configurable per exchange after experiment E-1):

- **Liveness evidence** (per connection): any data message, a venue ticker tick (Binance `@ticker` 1 s, Tokocrypto `@miniTicker` 1 s), or for Indodax a successful client ping round-trip plus a channel message or summary tick (cadence to verify). Each piece of evidence updates the connection's `last_evidence_at` (monotonic).
- **Synced connection:** the connection has a continuous sequence since its last reconciliation, and its latest applied version is ≥ the version from the latest REST reconciliation.
- **Market status** = `current` if at least one of the exchange's two connections is synced and has `last_evidence_at` within 5 s. Otherwise `stale`, until 30 s have passed since the most recent evidence on any connection, then `unavailable`. Silence shows as stale within about 6.5 s (5 s window + ≤ 1 s evaluation + ≤ 0.5 s delivery) and as unavailable at 30 s, matching AC-04.
- **Exchange status** = the worst of its markets' statuses, with reason. `synced_connections` (0, 1, or 2) is reported to operators.
- **Last trade age** is *not* a status input. A quiet market stays `current` while its feed is live (AC-09).

### Continuity and gap detection per exchange

| Exchange | Streams per connection | Continuity check | Gap/resync action |
| --- | --- | --- | --- |
| Binance | `<sym>@trade` + `<sym>@ticker` for 3 symbols on one combined connection | Ticker `L` (last trade id) each second must be ≤ last applied trade id within 2 s. Trade-id contiguity `t == last+1` is an extra check if E-1 confirms ids are contiguous per symbol. | Mark that connection unsynced. REST `GET /api/v3/trades?symbol=…&limit=1`, apply, then resume. |
| Tokocrypto | `<sym>@trade` + `<sym>@miniTicker` | `miniTicker.c` (close = last price) must equal the last applied price within 2 s. miniTicker has no trade id. | REST `GET https://www.tokocrypto.site/api/v3/trades?symbol=…&limit=1`, apply |
| Indodax | `market:trade-activity-<pair>` + `market:summary-24h` | Per-channel `offset` must increase by exactly 1. The trade row sequence number must increase. | Resubscribe with `recover:true, offset:<last>`. If recovery fails or the offset is too old, REST `GET /api/trades/<pair>`, then apply the max. |
| All | — | Periodic reconciliation every 30 s per market compares the REST latest trade with state | A mismatch older than 2 s is treated as a gap. Metric `reconcile_mismatch_total`. |

Redundant connections and forced disconnects:

- Each exchange has **two connections in the same node** that subscribe to the same streams. The state task drops the duplicate update by version, so either connection alone keeps the market `current`.
- **Staggered lifetimes:** the second connection opens about 12 h after the first, so the Binance and Tokocrypto 24 h rollovers never coincide.
- **Make-before-break** on each rollover or `serverShutdown`: open the replacement, wait until every stream has delivered a message, then close the old connection.
- **Indodax rebalancing:** reconnect if the close reason's `reconnect` flag allows it, then recover by offset.
- Customers see staleness only when **both** connections of a node lose liveness. That normally means the exchange, or the node's network path, is affected.

### Reference rate and conversion (FR-04)

- `USDT-IDR` reference = **median** of `price` over **independent sources** whose USDT/IDR status is `current` (with 2 sources, the mean of the two).
- Exchanges that publish the same trades are one source. Tokocrypto repeats Binance's trades, so the two count once: Binance's price is used, and Tokocrypto stands in while Binance is not current (D-6, decided 2026-12-18).
- Rate status: `current` with ≥ 2 sources; `current` with reason `single_source` with 1 source; `unavailable` with 0 sources. Customers can always see the rate's inputs.
- `CONVERTED_VALUE.status` = worst(quote status, rate status). If the rate is unavailable, the converted value is `unavailable` and the original USDT price is still shown (AC-03b).
- The BTC/IDR comparison uses **native IDR quotes** from all three exchanges and needs no conversion (ANALYSIS finding).

### Comparison (FR-05)

The node does not tell customers which exchange is "best". It provides groups (`asset`, `price_type`, `currency`) and the status of each member. A helper `comparison` block per group gives `min`, `max`, and `spread` computed **only over `current` members**, plus a `members_excluded` list with reasons, so clients never claim that a stale price is the best.

## API Design

Versioned public API under `/v1`. Operator API under `/ops/v1` on a separate internal port. `<api-host>` is a placeholder.

### Quote object (snapshot form)

The snapshot and REST responses carry full quote objects:

```json
{
  "market": "binance:BTC-IDR",
  "exchange": "binance",
  "base": "BTC",
  "quote": "IDR",
  "price_type": "last_trade",
  "price": "1502000000",
  "version": 902341177,
  "source_time": "2026-12-17T03:00:05.123Z",
  "received_at": "2026-12-17T03:00:05.201Z",
  "last_trade_at": "2026-12-17T03:00:05.123Z",
  "status": "current",
  "reason": null,
  "converted": null
}
```

USDT-quoted example with conversion:

```json
{
  "market": "binance:BTC-USDT",
  "price": "92450.10",
  "quote": "USDT",
  "status": "current",
  "converted": {
    "currency": "IDR",
    "value": "1501890874",
    "rate": { "id": "USDT-IDR", "value": "16245", "method": "median",
              "inputs": ["indodax:USDT-IDR", "binance:USDT-IDR"],
              "computed_at": "2026-12-17T03:00:05.150Z", "status": "current", "reason": null },
    "status": "current"
  }
}
```

The figures are illustrative only. Converted values are rounded to the target currency's tick (IDR: 1), with half-even rounding, documented in the contract.

### Compact update form

Updates carry only the fields that changed, keyed by market. Static fields (exchange, base, quote, price type) come from the snapshot. This keeps update events small without needing stream compression (see [Scalability and Performance](#scalability-and-performance)).

```json
{"seq":42,"q":{"binance:BTC-IDR":{"p":"1502000000","v":902341177,"t":1797490805123},
               "indodax:BTC-IDR":{"s":"stale","r":"feed_silent"}},
 "x":{"indodax":{"s":"stale","r":"feed_silent"}},
 "c":{"binance:BTC-USDT":{"cv":"1501890874","rv":"16245"}}}
```

| Key | Meaning |
| --- | --- |
| `p`, `v`, `t` | price, version, source time (epoch ms; Indodax values end in `000`) |
| `s`, `r` | status, reason (present only when changed) |
| `x` | exchange status changes |
| `c` | converted value `cv` and rate value `rv` changes |

### SSE stream `GET https://<api-host>/v1/stream`

| Request | Details |
| --- | --- |
| Query | `markets=*` or a comma-separated list (max 50); `convert=IDR` |
| Authentication | Mobile and fetch-based web clients: `Authorization: Bearer <token>`. Browser `EventSource`: HttpOnly, `SameSite` session cookie, because `EventSource` cannot set headers. **Never** a token in the query string. Authentication and authorisation complete **before** response headers are sent; failures return `401`/`403` as normal HTTP responses. |
| Response | `200`, `Content-Type: text/event-stream`, `Cache-Control: no-store`, `X-Accel-Buffering: no` |

| SSE event | Data | Purpose |
| --- | --- | --- |
| `snapshot` | Full state: `seq`, `server_time`, `quotes`, `exchanges`, `rates`, `comparison` | First event on every stream, and again after the connection lags (AC-01) |
| `update` | Compact delta (above) | At most one per 500 ms, only when something changed |
| `heartbeat` | `{"seq":n,"server_time":…}` | Sent when no update for 5 s. A named event (not an SSE comment), so client code can observe it. |
| `reconnect` | `{"reason":"deploy","retry_after_ms":…}` | Graceful drain: the client reconnects after the given jittered delay |
| `error` | `{"code":"auth_expired" or …}` | Terminal: sent before the server closes the stream |

The stream also sends `retry: 2000` once, so native `EventSource` waits about 2 s before reconnecting.

Client contract rules (to publish to client teams):

1. **Every (re)connect restarts from `snapshot`.** The server keeps no replay window, does not set SSE `id:` fields, and does not honour `Last-Event-ID`. A snapshot replaces all client state, including when the client lands on a different node.
2. Within one stream, `seq` increases by 1 per event, and a market's `version` never decreases.
3. **Client-side freshness:** if no event arrives for 10 s, mark every quote `stale` locally and reconnect. This protects the customer when *their own* connection dies silently, which the server cannot report.
4. Reconnect with exponential backoff (0.5 s → 30 s cap) and full jitter, honouring `reconnect.retry_after_ms`.
5. Changing the market selection means opening a new stream and closing the old one.
6. Close the stream when the app is backgrounded, and reopen it on foreground (cost lever R-6).

### REST

| Method and path | Response | Caching |
| --- | --- | --- |
| `GET /v1/snapshot?markets=*&convert=IDR` | Same body as the `snapshot` event | `Cache-Control: max-age=1` (CDN-friendly) |
| `GET /v1/markets` | Enabled markets and venue metadata | 60 s |
| `GET /v1/exchanges` | Exchange status objects | 1 s |
| `GET /ops/v1/feeds` (internal port) | This node: per exchange and connection, state, last evidence age, gaps, resyncs, rate-limit state, egress IP | none; internal + SSO |
| `GET /ops/v1/events?scope=exchange&id=indodax&since=…` (internal port) | This node's recent status transitions (ring buffer). Fleet history is in the log store. | none; internal |

Errors use `application/problem+json`. Breaking changes require `/v2`. Additive fields are allowed in `/v1`, and clients must ignore unknown fields and events.

## Database Design

There is **no database and no shared store**. Release 1 has no durable business records: quotes are ephemeral and rebuildable from exchanges in seconds, and history analytics are out of scope (C-1).

In-memory structures per node:

| Structure | Owner | Content | Bound |
| --- | --- | --- | --- |
| `MarketView` (published as `Arc` through `watch`) | State task | All quotes, statuses, exchange statuses, rate, conversions, view version | 9 markets |
| Connection table | Each adapter | `FEED_CONNECTION` rows, `last_evidence_at` (monotonic) | 2 per exchange |
| Status-event ring buffer | State task | Last 10,000 transitions on this node | Fixed size; older events only in the log store |
| Configuration | Loaded at start, hot-reloadable | Exchanges, symbol maps, thresholds, budgets | — |

Status events are also written as structured log records and kept 90 days in the log store. That is the fleet-wide history operators query (AC-08).

## Quality Attributes and Measurable Targets

Targets are copied from ANALYSIS (proposed). This table records how the design meets each one.

| Requirement or outcome | Metric and unit | Baseline or assumption | Target or budget | Workload or time window | Measurement method | Evidence status |
| --- | --- | --- | --- | --- | --- | --- |
| AC-02 update latency | receive → event written (s) | Budget: state merge ≤ 1 ms + conflation ≤ 500 ms + write ≤ 50 ms; no network hop inside the platform | p95 ≤ 1.0 s, p99 ≤ 2.0 s | 10k conns, 5 min | Node histogram `update_delivery_seconds` | Estimate; planned E-2 |
| End-to-end latency | source_time → event written (s) | Upstream network roughly 0.02–0.1 s (to verify) | p95 ≤ 2.0 s | 1 h | Histogram per exchange | Proposed; planned E-1 |
| NFR-02 | `current` quotes with no synced, live connection | Enforced by construction (status derived only from connection evidence) | 0 | continuous | Audit metric `freshness_violation_total` | Proposed; property test |
| AC-04 detection | last evidence → customer sees `stale` (s) | 5 s window + ≤ 1 s evaluation + ≤ 0.5 s conflation | ≤ 10 s | per incident | Fault injection | Estimate (≈ 6.5 s worst case) |
| AC-06 recovery | exchange healthy → `current` (s) | backoff cap 15 s + REST ≤ 2 s + first message | p95 ≤ 30 s | per incident | Fault injection, incident timeline | Estimate |
| Cross-node status divergence | time two nodes disagree on a market's status (s) | Independent evaluation | p95 ≤ 5 s | per incident | Compare per-node status-event timestamps | Proposed; observed in chaos tests |
| AC-07 capacity | connections at p95 ≤ 1 s | A-3 | 10k sustained, 20k test | 1 h soak | Load test E-2 | Proposed; planned |
| Node efficiency | SSE connections per vCPU at target | Rust (Tokio), shared `Bytes` frames | ≥ 5k conns/vCPU (to verify) | E-2 | Load test | Estimate |
| Cost | USD per connected-customer-hour | See Cost Estimation | Track; finance sets budget | monthly | Bill ÷ connection-hours | Estimate |
| NFR-10 | 418 bans | Backoff + per-IP budgets | 0 / month | monthly | Adapter metrics | Proposed |

## Technology Selection

Capabilities required by the design: many long-lived HTTP streaming connections with low memory per connection; precise monotonic timers; exact decimals; single-owner in-memory state; and simple operation by a small team.

| Capability | Recommended | Alternatives considered | Why / main tradeoff |
| --- | --- | --- | --- |
| Service language | **Rust** on the Tokio async runtime | Go; Node.js/TypeScript | Chosen by the requester (D-8). Lowest memory per connection, no garbage-collection pauses (tighter p99), zero-copy sharing of one encoded event across all connections, and `serde`-typed parsing that rejects exchange schema changes at the boundary. Rust's efficiency is what lets one node do ingest, state, and fan-out (D-3). Main tradeoff: slower delivery and harder hiring if the team is new to async Rust. |
| Customer transport | **Server-Sent Events** (D-9) | WebSocket; long polling | The stream is one-way: the customer chooses markets once, then only receives. SSE is plain HTTP, so it goes through the existing load balancer, WAF, and HTTP/2 multiplexing, and needs no protocol upgrade. Native browser `EventSource` reconnects automatically. Tradeoffs: `EventSource` cannot send headers (cookie auth on web); iOS has no built-in SSE client. WebSocket remains the choice if bidirectional features (for example, alerts or trading) enter scope. |
| HTTP server | `axum` (`axum::response::sse`), `tower` middleware for auth, limits, timeouts | `actix-web` | Tokio-native; one router for SSE, REST, and the ops API |
| Exchange clients | `tokio-tungstenite` with `rustls`; `reqwest` (rustls) for REST | Unified exchange libraries (CCXT) | Thin, owned adapters. Indodax's Centrifugo-style protocol needs only connect, subscribe, ping, and recover commands, implemented directly as JSON over WebSocket. |
| Serialization | `serde` / `serde_json`; one typed enum per exchange message family | Untyped `serde_json::Value` | Unknown or malformed messages fail parsing, are counted, and never advance a market version |
| Decimal arithmetic | `rust_decimal` (28 significant digits), serialized as strings | `f64` (rejected) | Exactness for IDR values above 10⁹ and USDT conversions |
| State | **In-process, single-owner task** publishing `Arc` snapshots via `tokio::sync::watch` | Shared Redis-compatible store (revision 1) | No network hop, no shared clock, no extra managed service. Tradeoff: nodes evaluate status independently (bounded divergence, measured). |
| Wire format | Snapshot: full JSON. Updates: **compact JSON deltas** | Protobuf/MessagePack; stream compression | Debuggable and browser-native. Compact deltas meet the egress plan without compression. Binary encoding only if E-2 shows egress over budget. |
| Telemetry | `tracing` + `tracing-opentelemetry`, OpenTelemetry metrics → managed backend | `metrics` + Prometheus exporter | Backend-neutral; the team picks Prometheus/Grafana or CloudWatch |
| Compute platform (reference AWS, A-5) | **Containers on a managed orchestrator** (for example, ECS on Fargate) behind an ALB with WAF | EKS; VMs | Lowest operational burden for one service. EKS is justified only if Client already runs Kubernetes. |

### Rust implementation guidance

These are design constraints for the implementing team, not optional style.

**Delivery concurrency model**

```mermaid
flowchart LR
    st["State task<br/>single owner of market state"]
    view["watch channel of Arc MarketView<br/>latest state, versioned"]
    tick["Conflation task<br/>interval 500 ms, MissedTickBehavior::Skip"]
    bc["broadcast channel of Frame<br/>Frame = Bytes, small capacity"]
    c1["SSE connection task 1<br/>filter, write timeout"]
    cn["SSE connection task N"]
    st --> view --> tick --> bc
    bc --> c1
    bc --> cn
    view -. "on Lagged: build snapshot" .-> c1
```

- **One encoding, shared by all.** The conflation task encodes each `update` event once, already in SSE wire format, into `bytes::Bytes`, and broadcasts it. Cloning `Bytes` only increments a reference count, so 10k connections share one buffer. Connections subscribed to a subset of markets get a per-tick filtered encoding, cached per distinct subscription set.
- **Slow consumers use broadcast lag semantics.** A connection that falls behind gets `RecvError::Lagged`. It then writes a fresh `snapshot` built from the `watch` view instead of the missed events. Each write has a timeout. A connection that keeps timing out is closed. No per-connection unbounded queue exists anywhere.
- **Disconnects release everything.** When the client goes away, the connection task ends and drops its broadcast receiver. No upstream work is tied to a customer connection.
- **No lock is held across `.await`.** Shared state is published as `Arc` snapshots through `watch` (copy-on-write), not behind a `Mutex`.
- **Graceful drain:** a `CancellationToken` tree (`tokio-util`). On shutdown the node stops accepting, sends `reconnect` with jitter to every stream, waits for a drain deadline, then exits.

**Ingest and state concurrency model**

- One supervised task per exchange connection, in a `JoinSet`. A failing connection task is restarted with backoff. It never affects other connections or exchanges (FR-07).
- Adapters send normalised quotes and liveness evidence to the state task. Quotes go through a per-market latest-value slot, so a burst of trades collapses to the newest. Evidence and gap/resync signals go through a small bounded channel. The state task is the only writer of market state.
- The 1 s freshness evaluation uses `tokio::time::interval` with `MissedTickBehavior::Skip` and `Instant`, never wall-clock time.
- There is no CPU-heavy or blocking work on the runtime. If any appears (for example, large REST bodies), it goes to `spawn_blocking`.

## Alternative Approaches

| Alternative | Description | Why not chosen |
| --- | --- | --- |
| **Revision 1: ingest service + shared Redis-compatible store + WebSocket gateways** | Two ingest replicas write to Redis via Lua; gateways read a Redis stream and fan out | Three components and a shared critical dependency, plus an extra network hop, for a 9-market workload that one Rust process handles. **Kept as the scale-out path:** adopt it when the fleet passes about 20 nodes (exchange connection and REST budgets, see [Scalability](#ingest-load-grows-with-nodes)) or if the business requires every customer to see the identical status at the same instant. |
| WebSocket transport | Bidirectional stream | No client-to-server messaging is needed. Upgrade handling, and compression maturity in Rust crates, add risk for no benefit. Revisit when bidirectional features enter scope. |
| Stream compression (gzip/Brotli over SSE) | Compress the event stream | Generic HTTP compression buffers events unless flushed per event. `tower-http`'s default predicate skips `text/event-stream` (verify for the chosen version). Per-connection compression contexts also cost memory (zlib defaults are about 256 KB per stream) and defeat shared-buffer encoding. Compact deltas meet the plan instead. Re-test in E-2 only if egress exceeds budget. |
| REST polling backend | Poll exchanges every 1–2 s; push changes | Freshness limited by the poll interval; Indodax 180 req/min caps the rate; no continuity evidence |
| One connection per exchange per node | Rely on a single connection | Every 24 h rollover or network blip becomes a visible stale period on that node; fails the AC-05b goal |
| Per-client unconflated push | Forward every trade to every client | Egress and CPU scale with trade bursts × clients; no benefit to humans viewing prices |

## Architecture Decisions and Tradeoffs

| ID | Decision | Status | Rationale | Tradeoff / revisit when |
| --- | --- | --- | --- | --- |
| D-1 | Latest traded price is the release 1 price definition | Proposed (OD-1) | Only definition with uniform sequencing on all three exchanges | Revisit if traders need bid/ask; needs depth-based adapters for Tokocrypto/Indodax |
| D-2 | Freshness comes from feed liveness + continuity, not trade age | Proposed | Avoids false stale on quiet markets; enforces the NFR-02 invariant | Thresholds need E-1 data, especially Indodax |
| D-3 | **Shared-nothing market nodes**: each node ingests all exchanges, owns state in memory, and serves its own customers | Proposed 2026-12-17; supersedes revision 1's active-active ingest + shared store | One service, no shared store, no internal network hop; failure of a node affects only its customers, who reconnect | Exchange connections and REST calls grow with node count; status may diverge between nodes for seconds. Revisit past about 20 nodes. |
| D-4 | Each node's **monotonic clock** decides freshness; wall-clock time is display-only | Proposed; supersedes revision 1's store `TIME` | No cross-node clock dependency; immune to wall-clock steps | Node-local judgement (see D-3) |
| D-5 | Conflated delta push, default 500 ms | Proposed | Bounds egress and CPU; latency budget fits p95 ≤ 1 s | 250 ms if product wants a snappier feel; roughly doubles egress |
| D-6 | Reference USDT/IDR = median of current, independent exchange rates; Binance and Tokocrypto count as one source | Source counting decided by requester 2026-12-18; method proposed (OD-2) | Consistent single yardstick; no external vendor; `single_source` is shown when only one real source is left | Not an official FX rate; must be labelled as such. Two sources cannot show which one is the outlier |
| D-7 | No database in release 1; status history goes to the log store | Proposed | Nothing durable to own; fewer components | Add a store when history analytics enters scope |
| D-8 | Rust (Tokio) for the service; Go is the fallback | Accepted by requester 2026-12-17 (OD-7, pending team-skill confirmation) | Lowest memory and tail latency for fan-out; makes the single-process node practical | Delivery slows if no engineer has shipped async Rust in production; revisit at the end of phase 1 if velocity is below plan |
| D-9 | **SSE** for customer delivery; no replay, every connect starts with a snapshot | Proposed 2026-12-17; supersedes revision 1's WebSocket | One-way stream over plain HTTP; works with the existing load balancer and WAF; no replay window to operate | Web auth via cookie; iOS needs a small SSE client; move to WebSocket if bidirectional features arrive |
| D-10 | Two staggered connections per exchange per node | Proposed | Hides rollovers and single-connection failures from customers without cross-node coordination | Doubles upstream connections (within documented limits) |

## Security Design

The data is public, but customer trust, availability, and Client's exchange IP reputation are the protected assets.

| Threat | Asset | Control |
| --- | --- | --- |
| Connection flooding, slow-loris | Node availability | WAF rate rules per IP; per-user and per-IP stream caps (for example, 5 per user); header, first-byte, and idle deadlines; max 50 markets per stream; request size limits |
| Slow consumer memory exhaustion | Node memory | Broadcast lag → snapshot; write timeout; persistent slowness → stream closed. No unbounded buffers. |
| Unauthorised use or scraping | Cost, licensing (OD-5) | Authentication before response headers (A-4); token or session expiry ends the stream with `error: auth_expired`; no credentials in URLs; anonymous users get the CDN-cached snapshot only |
| CSRF-style cross-site stream use (cookie auth) | Cost, licensing | `SameSite` cookie, strict CORS allow-list for the web origin, `Origin` check on `/v1/stream` |
| Spoofed or poisoned exchange data | Integrity, trust | TLS to exchanges with certificate validation; schema validation; reject non-positive or unparsable prices. A deviation of more than X % from the cross-exchange median raises an **operator alert only**, without suppressing the price, because real dislocations are what traders want to see. |
| Exchange IP ban (418) | Feed availability | Per-exchange connect and REST budgets enforced **per egress IP** (nodes in one AZ share an IP); honour `Retry-After`; egress IPs shown in the ops API |
| Operator API exposure | Internal data | Separate internal port; SSO; never routed through the public load balancer |
| Secrets | — | No exchange trading keys exist. The Indodax public WS token is a published static value, kept in config (not hard-coded) so it can rotate. |
| Supply chain | Build integrity | `Cargo.lock` committed, `cargo-deny` (licences, bans, sources) and `cargo-audit` (RustSec advisories) in CI, SBOM, image scanning, minimal/distroless images, non-root containers |
| Logging | Privacy | Logs carry connection ids and market ids, never tokens or cookies; no unbounded metric labels (no user ids) |

## Scalability and Performance

### Fan-out sizing (estimates; to verify in E-2)

Let `N` = connected clients, `f` = events per second per client (≤ 2 at 500 ms), `s` = average event bytes on the wire.

- Compact update per changed quote: about 60–70 B (`"binance:BTC-IDR":{"p":"…","v":…,"t":…}`). With about 3 of 9 markets changing per tick in busy periods, plus about 40 B of SSE and envelope framing, an update event is about **250 B uncompressed**.
- Planning number: **0.5 KB/s per connected client** (2 updates/s in busy periods, plus heartbeats). This is the same budget as revision 1, now reached without compression.
- Design point, `N = 10,000` peak: about 5 MB/s ≈ 40 Mbit/s egress, about 20k events/s.
- Memory: about 15–40 KB per connection (Tokio task, HTTP/2 or HTTP/1.1 stream buffers, no event copies), roughly 0.2–0.4 GB per 10k connections (estimate; measure in E-2).
- Node count: **3 × (1 vCPU, 2 GB)** for the 10k design point, at ≤ 5k connections per node, spread over 2 AZs. Three nodes are kept for availability. If one fails, the other two absorb its customers.
- Scale out on connections per node (target ≤ 5k) and CPU, with drain-aware scale-in.

### Ingest load grows with nodes

Each node ingests independently, so upstream load is proportional to node count `n`:

| Exchange limit (documented) | Per node | Nodes sharing one egress IP | Headroom |
| --- | --- | --- | --- |
| Binance: 300 connection attempts / 5 min per IP | 2 connections, about 2 rollovers/day | Up to about 10 per AZ IP | A simultaneous fleet restart of 10 nodes = 20 attempts, under 10 % of the limit |
| Binance: 1024 streams per connection | 6 streams | — | Not a constraint |
| Indodax: 180 REST req/min per IP | 6 req/min periodic reconciliation (3 markets every 30 s) + gap-triggered calls | Up to about 10 per AZ IP → about 60 req/min periodic | About two thirds left for gap-triggered calls |
| Tokocrypto: per-IP weights (no numbers published) | 6 req/min periodic | Up to about 10 per AZ IP | Unknown; measure `X-MBX-USED-WEIGHT` in E-1 |

The reconciliation budget is set per egress IP and divided among the nodes behind it, so adding nodes never multiplies past the limit. Instead, each node's reconciliation slows. **Ceiling:** about 20 nodes (about 100k connections at 5k per node) before moving to revision 1's shared ingest tier. That is roughly 10× the 12-month design point.

### Bottleneck order (expected)

1. Network egress (cost before capacity).
2. Node file descriptors and memory.
3. Exchange per-IP budgets once the fleet passes about 20 nodes.

## Reliability and Fault Tolerance

| Failure | Detection | Behaviour | Customer-visible effect |
| --- | --- | --- | --- |
| One exchange stops sending | No evidence on either connection, on every node | Its markets go stale, then unavailable, on all nodes; other exchanges unaffected | Only that exchange is marked; last price and time kept |
| One connection drops or gaps | Adapter continuity check | The other connection keeps the market current; the dropped one reconnects and resyncs | None |
| Scheduled 24 h rollover | Timer / `serverShutdown` | Make-before-break; the second connection is on a different 12 h phase | None |
| Exchange REST rate-limited (429) | HTTP status | Back off; continue on WS; reconciliation paused | None unless a gap needs REST |
| IP ban (418) on one AZ's egress IP | HTTP status, alert | Nodes behind that IP put that exchange in cooldown; nodes in the other AZ (other IP) continue | Customers on affected nodes see that exchange stale or unavailable. Operators can drain the affected nodes so customers move to healthy ones. |
| Node crash or kill | LB health check | Its customers reconnect (jittered) to the other nodes and get snapshots | Reconnect blip of a few seconds |
| New node starting | Readiness probe | Ready only when every enabled market is synced, or after 60 s (so a down exchange cannot block deploys) | None; no traffic until ready |
| Node's own network path degraded | Status differs from other nodes | Statuses on that node go stale; alert on cross-node divergence | Customers on that node see stale honestly; operator drains the node |
| Client network drops silently | Client-side 10 s rule | Client marks all stale locally and reconnects | Honest stale display |
| Exchange delists a pair | Symbols poll (hourly) | Market → unavailable (`market_halted`); config change disables it | Clearly marked |

Retry policy: exponential backoff with full jitter (base 0.5 s, cap 15 s for WS, 60 s for REST). There is a per-IP connect budget per exchange, and a circuit breaker opens to `cooldown` after repeated failures.

## Observability

### Key metrics (labels: node, exchange, market, connection)

| Metric | Answers |
| --- | --- |
| `feed_connection_state` (gauge), `feed_last_evidence_age_seconds` | Is each connection on each node alive and synced? |
| `market_status` (gauge per status) and `status_transitions_total{to,reason}` | What do customers on each node see, and why? |
| `market_status_divergence` (fleet query: nodes disagreeing per market) | Is a problem exchange-wide or node-local? |
| `gap_detected_total`, `resync_total`, `resync_duration_seconds` | How often are updates missed, and how long does recovery take? |
| `reconcile_mismatch_total` | Is the WS view silently diverging from REST? |
| `exchange_http_status_total{code}` (429/418/403), `rest_budget_remaining{egress_ip}` | Are we near or over the rate limits? |
| `update_delivery_seconds` (histogram) | Latency from receipt to event written |
| `sse_streams`, `sse_lagged_total`, `sse_write_timeouts_total` | Capacity and slow consumers |
| `bytes_sent_total`, `events_sent_total` | Egress cost drivers |
| `freshness_violation_total` | Invariant audit (must stay 0) |
| Synthetic probe `probe_e2e_latency_seconds` | Customer view from outside, per market |

**Exchange-side or market-side?** Because nodes are independent, a problem seen by **every** node at once is almost certainly at the exchange. A problem seen by one node, or by the nodes behind one egress IP, is on Client's side. The dashboard shows this directly, which feeds the availability split in ANALYSIS (exchange-caused vs market-caused).

### SLOs and alerts (proposed)

| SLO / alert | Condition | Severity |
| --- | --- | --- |
| Market availability | Per market, connection-weighted `current` time across nodes ≥ 99.5 %/month; burn-rate alert at 2 % in 1 h | Page if market-caused; ticket if exchange-caused |
| Exchange unavailable | Any exchange `unavailable` on all nodes > 2 min | Page (confirm exchange-side) |
| Node-local degradation | A market stale on some nodes but current on others > 60 s | Page (drain the node) |
| Update latency | p95 > 1 s for 10 min | Page |
| Single connection down | One of two connections unsynced > 5 min | Ticket |
| Rate-limit danger | Any 418, or 429 > 5/min | Page (418), ticket (429) |
| Freshness invariant | `freshness_violation_total` > 0 | Page (correctness bug) |

### Operator experience (AC-08)

- **Dashboard:** a 3 × 3 status grid (exchange × pair) per node, a divergence panel, last evidence age per connection, gaps/resyncs timeline, latency histograms, streams, egress.
- **`/ops/v1/feeds` and `/ops/v1/events`** answer "which exchange, since when, how stale, which reason, recovered at" for one node. The log store answers the same across the fleet.
- **Structured logs** carry `node`, `exchange`, `market`, `connection`, and `version`. Traces cover reconcile and resync paths.

## DevOps and Deployment Architecture

Reference deployment on AWS (A-5, to confirm):

- Region: Asia Pacific (Jakarta) `ap-southeast-3`, 2 Availability Zones (AZs).
- Edge: AWS WAF → Application Load Balancer. HTTP/2 to clients, so many streams share one connection. Idle timeout ≥ 60 s with the 5 s heartbeat. Verify that responses are streamed without buffering through the real path, including any CDN.
- Compute: ECS on Fargate, one service: `market-node`, 3+ tasks across 2 AZs, autoscaling on streams per task and CPU.
- Egress: one NAT gateway per AZ, giving **two static egress IPs**. Budgets for exchange limits are enforced per IP (R-3).
- No data store to provision.
- Telemetry: OpenTelemetry collector → metrics/logs backend; synthetic probes from outside the VPC.
- Infrastructure as Code: Terraform or AWS CDK (team choice; one tool for all environments).
- Environments: `dev` (single node, simulator-fed), `staging` (live exchanges, 2 nodes), `prod`.

## CI/CD, Configuration, and Release Strategy

Pipeline per commit:

1. `cargo fmt --check`, `cargo clippy -D warnings`, unit tests, property tests with `proptest` (status machine invariants), time-compressed async tests with `tokio::time::pause`, `cargo-deny` and `cargo-audit`.
2. Integration tests against the **exchange simulator** with fault scenarios (see Testing Strategy).
3. Build reproducible images (pinned base, SBOM, vulnerability scan; fail on critical).
4. Deploy to staging, then run the **live contract canary** (read-only connection to each real exchange; verify schemas and that all 9 markets become `current` within 60 s).
5. Manual promotion to production, or automatic after a 24 h staging soak for release candidates.

Configuration:

- Versioned file per environment: exchanges, endpoints, symbol maps, enabled markets, thresholds (`liveness_window`, `unavailable_after`, `conflation_interval`), per-IP budgets, Indodax token.
- Thresholds and market enablement reload without restart. Every change is logged as a `config_changed` status event.

Release:

- **Rolling, one node at a time.** A new node starts, syncs all markets (readiness), and joins the load balancer. Then one old node drains: it stops accepting, sends `reconnect` with jitter spread over 60 s, and exits. Surge capacity covers the reconnects.
- **Rollback:** redeploy the previous image tag. Config rollback is the previous version. No data migrations exist.
- **Change safety metrics:** deployment frequency, failed-change rate, and time to restore.

## Backup, Recovery, and Operational Ownership

- **Data:** quotes and statuses are ephemeral and rebuilt from exchanges in seconds, so the recovery point objective is not applicable. Status-event history is retained in the log store (90 days). Configuration lives in git.
- **Recovery objectives (proposed):** platform RTO ≤ 15 min for loss of an AZ or of all nodes. Single-region by design (A-5). A cross-region standby is deferred until a business availability target requires it; with no data store, it would be an identical stack plus DNS failover.
- **Runbooks (to write in phase 3):** exchange outage (confirm exchange-side via its status page, communicate), IP ban (drain affected AZ's nodes, wait or rotate the IP, check budgets), node-local degradation (drain node), overload (scale out, raise conflation interval), bad config rollback, schema change at an exchange.
- **Ownership:** the market-data team owns the service and on-call. Product owns status messaging to customers during exchange incidents. Legal owns OD-5.

## Testing Strategy

### Test levels

| Level | Scope | Key cases |
| --- | --- | --- |
| Unit | Adapter parsers, normaliser, decimal and rounding, median rate, compact delta encoding | Venue schemas, second vs ms time, malformed messages, rounding half-even |
| Property (`proptest`) | State task | Random interleavings of quotes from two connections, evidence, gaps, connection loss, and clock advance: never `current` without a synced, live connection; versions monotonic; duplicate updates idempotent |
| Integration (simulator) | One node with an **exchange simulator** that replays recorded feeds (from E-1) and injects faults | See acceptance table below |
| Contract canary | Live exchanges, read-only | Schemas unchanged; 9 markets current within 60 s; symbol lists still contain configured pairs |
| Client contract | SSE through the real load balancer path | Events arrive unbuffered; `EventSource` reconnect; cookie and Bearer auth; `reconnect` drain handling |
| Load | Nodes with 10k/20k synthetic SSE clients | p95 latency, memory, CPU, egress per client, lag handling |
| Soak | Staging ≥ 48 h on live feeds | Crosses 24 h rollovers on both connections with zero stale periods (AC-05b) |
| Chaos | Staging | Kill a node, kill one connection, block one AZ's egress to one exchange, inject 418 |

### Acceptance traceability

| AC | Test | Pass condition |
| --- | --- | --- |
| AC-01 | Integration: open stream with `markets=*` | `snapshot` ≤ 2 s with all fields for every enabled market |
| AC-02 | Integration + load: simulator emits trade | Client receives the version within p95 ≤ 1 s |
| AC-03a/b | Integration: toggle USDT/IDR sources current/stale | Converted values, rate inputs, and statuses as specified; `single_source` flagged |
| AC-04 | Fault: silence both Indodax connections | Stale ≤ 10 s, unavailable at 30 s; other exchanges' latency unchanged (compare histograms) |
| AC-05 | Fault: offset gap, trade-id gap, ticker `L` ahead, both connections dropped | Stale with correct reason until resync; then current |
| AC-05b | Fault: `serverShutdown` and 24 h lifetime on each connection (time-compressed); single connection killed | No status change |
| AC-06 | Fault: restore feed | Current ≤ 30 s with new timestamps |
| AC-07 | Load: 10k sustained, 20k stress, 5 % slow clients; kill one node mid-test | p95 ≤ 1 s for healthy clients; no version regression within a stream; slow clients get snapshots or are closed, never blocking others; displaced clients resnapshot on other nodes |
| AC-08 | Game day | Operator answers the 4 questions from dashboard, ops API, and log store within 5 min, including whether the cause is exchange-side or node-local |
| AC-09 | Simulator: no trades for 10 min, ticker continues | Stays current; `last_trade_at` unchanged |

## Cost Estimation

These are **order-of-magnitude estimates, not quotes**. Verify with the cloud provider's pricing calculator for the chosen region before budgeting.

| Item | Sizing (10k peak, 30 % average concurrency) | Estimate basis |
| --- | --- | --- |
| Node compute | 3 × (1 vCPU, 2 GB) always on, autoscale at peak | Small fixed cost; the only compute line |
| Data store | none | Removed compared with revision 1 (2 managed nodes) |
| Load balancer + WAF + NAT ×2 | Hourly + data processing | Small fixed + per-GB |
| Telemetry | Metrics cardinality ≈ 3 nodes × 9 markets × ~20 series + 6 connections per node; logs mostly status events | Small |
| **Customer egress** | 3,000 average connections × 0.5 KB/s × 2.63 M s/month ≈ **3.9 TB/month** | **Dominant variable cost**; at an assumed USD 0.09–0.15/GB ≈ USD 350–600/month |

Cost per connected-customer-hour = monthly total ÷ connection-hours (here about 2.2 M). With fixed costs in the low hundreds of USD per month (assumption, lower than revision 1 without the store and the separate ingest service), this is on the order of **USD 0.0003–0.0007 per connected hour**, dominated by egress.

Cost levers, in order of impact: conflation interval (500 ms → 1 s roughly halves egress), closing streams in backgrounded apps, subscription filtering, and binary encoding or stream compression (only if E-2 shows egress over budget).

## Implementation Plan

Effort estimates assume 2 backend engineers, at least one of whom has shipped async Rust in production, plus shared DevOps support. If neither has, add roughly 30–50 % to phases 1–2 for ramp-up (estimate). Team size is unknown (A-6), so these are estimates.

| Phase | Scope | Exit criteria | Estimate |
| --- | --- | --- | --- |
| 0. Feed experiment E-1 | Record 48 h of all 9 markets from Jakarta (both feeds and REST). Measure message rates, longest no-trade gaps, Indodax summary cadence and offset/recover boundary, Binance trade-id contiguity, network RTT, forced-disconnect frequency, Tokocrypto REST weight usage, and the relationship between Indodax `tid` and the WS sequence number. | Experiment record with thresholds proposed for OD-4; recorded feeds for the simulator | 1 week |
| 1. Ingest + state | 3 adapters with redundant connections, normaliser, state task, reconciliation with per-IP budgets, exchange simulator, property tests | AC-04/05/05b/06/09 pass in simulator; staging current for all 9 markets for 48 h | 2–3 weeks |
| 2. Delivery + API | SSE stream, compact deltas, conflation, shared encoding, REST snapshot, auth (Bearer + cookie), limits, client contract doc, SSE client guidance for iOS/Android/web | AC-01/02/03 pass through the real load balancer path; contract published to client teams | 1.5–2 weeks |
| 3. Operations | Dashboards (incl. divergence), alerts, ops API, status-event export, runbooks, IaC for prod | AC-08 game day passes | 1 week |
| 4. Hardening + launch | Load test E-2, chaos tests, 48 h soak, cost check, legal clearance OD-5 | AC-07 passes at 20k; targets agreed (OD-4); go/no-go | 1–2 weeks |

### Experiment records (planned, not executed)

**E-1 Feed characterisation**

- *Question:* Are the proposed liveness (5 s) and unavailable (30 s) thresholds right per exchange, and what continuity signals hold in practice?
- *Method:* 48 h recording in the target region, raw messages with local receive timestamps; offline replay analysis.
- *Metrics:* message rate per market (p50/p99/max), no-trade gap distribution, heartbeat/summary cadence, gap and disconnect counts, RTT, REST weight headers.
- *Pass:* thresholds chosen so that a healthy feed has a false-stale probability below 0.1 % of minutes per market, and detection stays ≤ 10 s.

**E-2 Node capacity and egress**

- *Question:* Can 3 nodes hold 20k SSE streams at p95 ≤ 1 s while ingesting live-rate replays, and what are the actual bytes per client-second?
- *Method:* Load generator replaying E-1 recordings through the simulator; 10k and 20k SSE clients through the staging load balancer; 5 % artificially slow; one node killed mid-run; 1 h soak each.
- *Metrics:* delivery latency p95/p99, CPU, memory per stream, bytes per client-second, lag events, reconnect storm duration after a node kill.
- *Pass:* AC-07 met with ≥ 30 % CPU headroom on the remaining nodes after one is killed. Measured bytes per client-second replace the 0.5 KB/s planning number in the cost model.

### Decisions needed to start

Phase 0 can start immediately: it is read-only against public APIs. Phase 1 needs OD-1, OD-2, and OD-7 confirmed (or accepted as the defaults above). Public launch needs OD-5 (legal) and OD-4 (agreed targets).
