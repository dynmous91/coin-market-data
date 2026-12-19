# Market Data: System Design

| | |
| --- | --- |
| Status | Proposed, for technical review |
| Date | 2026-12-19 |
| Based on | [REQUIREMENTS.md](../REQUIREMENTS.md), [ANALYSIS.md](ANALYSIS.md) |
| Scope change | 2026-12-19: permanent price history added |
| Evidence | Feed behaviour marked *measured* comes from the analysis. Everything about this system's own performance is an estimate until built and tested. |

## Design objectives

1. Never show an old price as if it were live.
2. Show a change within 1 s of receiving it, for 95% of updates and 1,000 viewers.
3. Show a disruption within 10 s and recover within 30 s of the source returning.
4. Keep one exchange's failure away from the others.
5. Record every quotation from launch, permanently, and be honest about gaps.
6. Keep the system small enough for one team to run.

## Proposed solution

One service keeps one live connection to each exchange, holds the latest state of nine quotations in memory, and pushes changes to browsers. The same service writes one-second price records to PostgreSQL, which is the permanent history.

The live view never waits for the database. If the database is down, live prices continue and records queue on local disk. No message broker is needed.

## Architecture overview

### System context diagram

```mermaid
flowchart LR
  IDX[Indodax] -->|trades| CMD
  BIN[Binance] -->|trades| CMD
  TKO[Tokocrypto] -->|trades| CMD
  CMD[Market Data] -->|live prices and status| C[Customers and traders]
  CMD -->|metrics, status, alerts| O[Operators]
```

### Container diagram

```mermaid
flowchart LR
  B[Browser<br/>market view] -->|HTTPS, HTTP/2| P[Reverse proxy<br/>TLS, static files, limits]
  P -->|snapshot, event stream, history| S[Market data service<br/>single process]
  S -->|one-second records| DB[(PostgreSQL<br/>permanent history)]
  S --- SP[(Local disk queue)]
  DB -->|backups| BK[(Off-site storage)]
  S -->|WebSocket and REST| E[Three exchanges]
  M[Prometheus] -->|scrapes private port| S
  M --> G[Grafana<br/>operator dashboard]
  M --> A[Alertmanager]
```

### Component diagram

```mermaid
flowchart LR
  AI[Indodax adapter] --> Q[Quote store<br/>one writer]
  AB[Binance adapter] --> Q
  AT[Tokocrypto adapter] --> Q
  H[Health evaluator<br/>1 s tick] --> Q
  Q --> N[Normalizer and comparison]
  N --> D[Publisher<br/>500 ms window]
  D --> X[Snapshot API and event stream]
  Q --> OB[Metrics and disruption log]
  AI --> R[Recorder]
  AB --> R
  AT --> R
  R --> DB[(PostgreSQL)]
  G[Gap repairer] --> DB
  DB --> HA[History API]
```

| Component | Owns | Must not do |
| --- | --- | --- |
| Adapter, one per exchange | Connection, subscription, parsing, gap detection, quiet-feed audit | Decide what customers see |
| Quote store | Latest accepted trade and feed state | Accept an older trade over a newer one |
| Health evaluator | Moving quotations between states | Infer failure from trade age alone |
| Normalizer | IDR values and comparison | Use a rate from another exchange |
| Recorder | Building one-second records from **every** trade; writing in batches | Slow down adapters or the live view |
| Gap repairer | Finding missing periods and refilling them from exchange history | Overwrite a more complete record |
| History API | Time lookups and period queries | Use the live view's resources without limit |
| Publisher | One consistent numbered snapshot per window | Queue history for slow viewers |

Binance and Tokocrypto speak the same protocol, so they share adapter code with different configuration. They still run as separate tasks, so one can fail alone.

### Sequence diagram

```mermaid
sequenceDiagram
  participant E as Exchange
  participant A as Adapter
  participant S as Store
  participant P as Publisher
  participant V as Viewer
  A->>E: connect and subscribe
  A->>E: read latest trade by REST
  E-->>A: latest trade
  A->>S: accept trade, feed confirmed
  V->>P: open event stream
  P-->>V: full snapshot
  E-->>A: new trade
  A->>S: accept if newer
  S->>P: state changed
  P-->>V: changed quotations within 500 ms
  Note over E,A: connection goes silent
  A->>S: no reply for 7 s, mark stale
  P-->>V: stale status
  A->>E: reconnect, resubscribe, read latest
  A->>S: confirmed, mark current
  P-->>V: current status and new time
```

### Data flow diagram

The component diagram shows the live flow. History flows as follows:

```mermaid
flowchart LR
  T[Every trade] --> B[One-second record<br/>closes 2 s after the second ends]
  B --> K[Local disk queue]
  K --> S1[(price_1s)]
  X[Exchange history API] -->|repairs| S1
  X -->|Indodax minute repairs| M1
  S1 --> M1[(price_1m)] --> H1[(price_1h)] --> D1[(price_1d)]
```

### Entity relationship diagram

```mermaid
erDiagram
  QUOTATION ||--o{ PRICE_1S : has
  QUOTATION ||--o{ PRICE_ROLLUP : summarised_in
  QUOTATION ||--o{ RECORDING_GAP : may_have
  QUOTATION ||--o{ STATUS_PERIOD : has
  QUOTATION {
    smallint id PK
    text exchange
    text pair
    text liquidity_group
    timestamptz recording_started_at
  }
  PRICE_1S {
    smallint quotation_id PK
    timestamptz second PK
    numeric open
    numeric high
    numeric low
    numeric close
    numeric base_volume
    int trade_count
    smallint source
  }
  PRICE_ROLLUP {
    smallint quotation_id PK
    timestamptz bucket PK
    numeric open
    numeric high
    numeric low
    numeric close
    numeric base_volume
    int trade_count
    smallint detail
  }
  RECORDING_GAP {
    bigint id PK
    smallint quotation_id FK
    timestamptz started_at
    timestamptz ended_at
    text state
    text repaired_detail
  }
  STATUS_PERIOD {
    bigint id PK
    smallint quotation_id FK
    text status
    text reason
    timestamptz started_at
    timestamptz ended_at
  }
```

`PRICE_ROLLUP` stands for three tables with the same shape: `price_1m`, `price_1h` and `price_1d`.

### Requirement coverage

| Requirement | Met by |
| --- | --- |
| FR-01 Aggregation | Adapters |
| FR-02 Unified view | Quotation model, snapshot API |
| FR-03 Live updates | Publisher, event stream |
| FR-04 Normalization | Normalizer |
| FR-05 Comparison | Comparison rules, liquidity groups |
| FR-06 Freshness | Quotation states, health evaluator |
| FR-07 Availability | Independent adapters, per-quotation status |
| FR-08 Recovery | Reconnect, audit and confirmation rules |
| FR-09 Operations | Metrics, disruption log, dashboard, alerts |
| FR-10 Price recording | Recorder, local queue, gap repairer, PostgreSQL |
| FR-11 Price tracing | History API and history view |

## Domain model

| Concept | Key facts |
| --- | --- |
| Quotation | Identified by exchange and pair. Holds last price, trade time, received time, confirmed time, status. |
| Feed | One exchange connection. Holds connection state, last inbound time, retry count. |
| Liquidity group | `indodax`, or `binance-shared` for Binance and Tokocrypto. Assigned per pair in configuration. |
| Conversion | IDR value, rate, rate trade time, usable or the reason it is not. |
| Comparison | Per asset: eligible quotations, lowest, highest, difference. |
| Price record | One quotation in one second: open, high, low, close, volume, trade count, source. |
| Recording gap | A period not recorded, and whether it was repaired to the second, the minute, or not at all. |
| Disruption | Exchange, affected pairs, start, end, cause category. |

### Quotation states

```mermaid
stateDiagram-v2
  [*] --> Unavailable
  Unavailable --> Current: connected, subscribed, latest trade confirmed
  Current --> Stale: feed lost or audit mismatch
  Stale --> Current: latest trade confirmed
  Stale --> Unavailable: 30 s without recovery
```

### Rules that must always hold

1. A quotation is Current only while its connection is alive, its subscription is acknowledged, and a latest trade has been confirmed since the last reconnect.
2. Trade age never changes status. It only decides comparison eligibility.
3. A trade is accepted only if it is newer: by trade ID for Binance and Tokocrypto, by sequence number for Indodax. Indodax REST trades, which use different IDs, compare by trade time, and the stream wins ties.
4. Prices use exact decimals. Converted IDR values are rounded to whole rupiah only for output.
5. A converted value always carries its original price, rate and rate time.
6. One quotation has at most one record per second. Writing the same record twice changes nothing.
7. A second with no record means no trade, unless a recording gap covers it.
8. A repair replaces a record only if it has at least as many trades.

### Comparison rules

A quotation is eligible when it is Current, its last trade is no more than 60 s old, and, if converted, its rate is Current and no more than 5 minutes old.

For each asset:

1. Group eligible quotations by liquidity group.
2. Choose one per group, preferring a direct BTC/IDR price over a converted one because it has no rate error. If Binance and Tokocrypto are both eligible, use the highest trade ID and name both.
3. Publish lowest, highest and difference only if at least two groups remain. Otherwise publish the reason, such as `only_one_independent_market`.

The comparison names the method used (direct or converted), because the Binance group will switch between them as BTC/IDR trades come and go.

## API design

The [API contract](openapi.json) is authoritative and generated from the code. It describes every field, reason, limit and error. This section records the design intent behind it.

### `GET /v1/markets`

Returns the full current snapshot. Values below are illustrative.

```json
{
  "version": 18342,
  "generatedAt": "2026-12-19T02:15:00.500Z",
  "quotes": [
    {
      "exchange": "binance",
      "pair": "BTC/USDT",
      "base": "BTC",
      "quote": "USDT",
      "price": "47185.94",
      "priceType": "last_trade",
      "status": "current",
      "statusReason": null,
      "lastTradeAt": "2026-12-19T02:15:00.120Z",
      "feedConfirmedAt": "2026-12-19T02:15:00.310Z",
      "liquidityGroup": "binance-shared",
      "comparable": true,
      "idr": {
        "value": "871524312",
        "method": "converted",
        "rate": "18470",
        "rateExchange": "binance",
        "rateTradeAt": "2026-12-19T02:14:49.000Z",
        "usable": true,
        "reason": null
      }
    }
  ],
  "comparisons": [
    {
      "asset": "BTC",
      "currency": "IDR",
      "available": true,
      "reason": null,
      "lowest": { "exchanges": ["indodax"], "value": "871212000", "method": "direct" },
      "highest": { "exchanges": ["binance", "tokocrypto"], "value": "871524312", "method": "converted" },
      "difference": "312312",
      "differencePercent": "0.04"
    }
  ]
}
```

### `GET /v1/stream`

Server-Sent Events over HTTPS:

| Event | When | Content |
| --- | --- | --- |
| `snapshot` | On every connect or reconnect | Same body as `/v1/markets` |
| `update` | At most every 500 ms, only when something changed | `version`, plus changed quotations and comparisons in full |
| `heartbeat` | After 3 s without another event | `version` and server time |

Contract rules:

- Prices are strings, so browsers do not lose precision. Times are UTC in ISO 8601.
- Each changed quotation is sent whole, so a client replaces it without merging fields.
- `version` increases within one server process. Reconnecting always brings a new snapshot, so missed updates need no replay.
- New optional fields may be added to `v1`. Removing or redefining a field needs `v2`.
- If no event arrives for 8 s, the client marks all prices as not live and reconnects with a randomised delay.
- At capacity the server returns `503` with `Retry-After`; per-client limits return `429`.

### `GET /v1/history/at`

Answers "what was the price at this moment?" Parameters: `exchange`, `pair`, `at`.

```json
{
  "exchange": "indodax",
  "pair": "BTC/IDR",
  "requestedAt": "2026-12-22T07:05:30Z",
  "price": "871346000",
  "currency": "IDR",
  "priceAt": "2026-12-22T07:05:27Z",
  "detail": "second",
  "certain": true,
  "reason": null,
  "idr": { "value": "871346000", "method": "direct", "rate": null, "rateAt": null }
}
```

`certain` is `false` when a gap lies between `priceAt` and the requested moment. A time before recording began returns `404` with the start time. A future time returns `400`.

### `GET /v1/history`

Returns prices over a period. Parameters: `exchange`, `pair`, `from`, `to`, `interval` (`1s`, `1m`, `1h`, `1d`), `currency` (`original` or `idr`).

```json
{
  "exchange": "indodax",
  "pair": "BTC/IDR",
  "interval": "1m",
  "currency": "IDR",
  "recordingStartedAt": "2026-12-21T00:00:00Z",
  "points": [
    {
      "at": "2026-12-22T07:05:00Z",
      "open": "871212000", "high": "871412000", "low": "870837000", "close": "871346000",
      "volume": "0.04120000", "trades": 9, "detail": "second"
    }
  ],
  "gaps": [
    { "from": "2026-12-22T07:20:00Z", "to": "2026-12-22T07:31:00Z", "state": "open" }
  ],
  "nextFrom": null
}
```

History rules:

- `from` is included and `to` is excluded. At most 1,000 points per response; `nextFrom` continues the query.
- Periods without trades return no point. The client may carry the last price forward, but not across a gap.
- Converted BTC/USDT history returns only `close`. The highest BTC price and highest rate may occur at different moments, so a converted high or low would be invented.
- Conversion uses the last recorded rate, up to 5 minutes old and not across a gap. Otherwise the converted value is absent, with a reason.
- Day records start at 00:00 UTC (07:00 in Jakarta), matching the exchanges' common convention. The interface displays Jakarta time. Local days can be built from hour records if preferred.
- If the database is unavailable, history returns `503` while the live endpoints keep working.

### Private endpoints

`/livez`, `/readyz`, `/metrics`, `/ops/status` and the API reference (`/docs`, `/openapi.json`) listen on a separate private port. Readiness needs the service to be initialised, not every exchange to be up; otherwise one exchange outage would remove the whole service.

## Interface design

One responsive page, in plain Indonesian (language to be confirmed):

- **BTC and USDT sections**, each with the comparison first and the exchange quotations below it.
- **Each quotation** shows exchange, pair, original price, IDR value, status in words, and last-trade age.
- **Converted prices** say so beside the value, with the rate and its time.
- **Shared market note:** "Binance and Tokocrypto use the same market for this pair."
- **Comparison note:** differences exclude fees and may not be available to trade.

| State | What the viewer sees |
| --- | --- |
| Loading | Labelled placeholders, no zero prices |
| Stale | Price kept, dimmed, with "Delayed since 09:14:20" |
| Unavailable | Last known price and time, or "No price available" |
| No recent trades | "Connected, last trade 6 min ago" |
| Viewer offline | Page banner: "Connection lost. Prices are not live." |

**Price history view**, opened from any quotation:

- A line chart with periods of 1 hour, 1 day, 1 week, 1 month, 1 year and all.
- A date and time field that answers "price at this moment".
- Gaps drawn as breaks in the line and described in text, never joined.
- A table alternative to the chart, for screen readers and copying.

Status uses text and an icon as well as colour. Screen readers announce status changes, not every price tick. Price highlights respect reduced-motion settings.

## Database design

PostgreSQL holds the permanent history. Live state stays in memory and does not depend on it.

| Table | One row per | Kept | Estimated growth |
| --- | --- | --- | --- |
| `price_1s` | Quotation and second with trades | Permanently | 72 million rows, 12 GB a year |
| `price_1m`, `price_1h`, `price_1d` | Quotation and period with trades | Permanently | Under 1 GB a year together |
| `recording_gap` | Missing period | Permanently | Very small |
| `status_period` | Status change | Permanently | Very small |

- **Primary key:** quotation, then time. It serves both "price at a moment" and period queries, so no other index is needed.
- **Partitions:** `price_1s` is split by month, with partitions created three months ahead and an alert if the next is missing. Old months can move to cheaper storage later.
- **Summaries:** built from one-second records and rebuilt for any period touched by a late or repaired record. An Indodax minute repair writes straight to `price_1m`, marked with minute detail and with no trade count (Indodax does not supply one), and is never overwritten by an incomplete rebuild.
- **Shared market:** Binance and Tokocrypto are stored separately even though their prices match, because their recording gaps can differ and every price must name its exchange. This costs about 6 GB a year.
- **Permissions:** the recorder may insert and update; the history API may only read; neither may delete.

### Recording and repair

1. The recorder sees every trade, before the live view's 500 ms window skips any.
2. It closes each second 2 s after it ends, to allow for late arrivals, and puts the record in the local disk queue.
3. The queue writes to PostgreSQL about once a second and removes records only after the database confirms them.
4. On startup, reconnect, or a detected missed trade, the repairer opens a gap from the last complete second and fills it from the exchange.
5. The gap closes only when the replacement data covers the whole period.

| Situation | Repair |
| --- | --- |
| Binance or Tokocrypto gap | Their one-second history |
| Indodax gap fully covered by its last 500 trades | Rebuild whole seconds from those trades |
| Longer Indodax gap | Its one-minute history; mark detail as `minute` |
| Exchange has no data for the period | Keep the gap, marked permanent |

A daily job compares the previous day with each exchange's own one-minute history and repairs differences. This catches losses that the live checks missed.

## Quality attributes and measurable targets

| Attribute | Target | How it is met | How it is checked |
| --- | --- | --- | --- |
| Delivery latency | p95 ≤ 1 s (agreed) | Budget below | Load test with browser-side timing |
| Disruption visible | ≤ 10 s (agreed) | Budget below | Fault injection |
| Recovery | ≤ 30 s (agreed) | Retry delay capped at 10 s | Fault injection |
| Capacity | 1,000 viewers (agreed) | Shared, pre-encoded messages | Load test for 30 min |
| History completeness | 99.9% of minutes a month (proposed) | Disk queue, gap repair, daily comparison | Completeness metric |
| History lookup | p95 ≤ 500 ms (proposed) | Primary key order, summaries, 1,000-point limit | Test with five years of generated data |
| Memory | ≤ 256 MB at 1,000 viewers (proposed) | One pending state per viewer | Load test |
| CPU | ≤ 50% of one core at 1,000 viewers (proposed) | Encode once per update | Load test |

**Delivery budget (estimate):**

| Step | p95 |
| --- | ---: |
| Parse, store, compare | 10 ms |
| Wait for the publishing window | 475 ms |
| Network to the viewer | 150 ms |
| Browser update | 50 ms |
| **Total** | **685 ms** |

The first change after a quiet period is sent at once.

**Disruption budget (worst case, estimate):**

| Failure | Calculation | Total |
| --- | --- | ---: |
| Connection closes | Immediate, plus publishing | under 1 s |
| Connection goes silent | 7 s silence + 1 s tick + 0.5 s publish | 8.5 s |
| One subscription dies silently | 4 s audit + 2 s REST timeout + 2 s grace + 1 s tick + 0.5 s publish | 9.5 s |
| Viewer loses Client | 8 s without an event | 8 s |

The third case assumes REST shows a new trade promptly and that a new trade exists. With no new trades, there is nothing wrong to detect: the displayed price is still the latest.

## Technology selection

| Need | Recommendation | Why | Main alternative |
| --- | --- | --- | --- |
| History store | PostgreSQL, monthly partitions | 12 GB a year and a few writes a second are well within reach; exact decimals; standard backups | TimescaleDB or ClickHouse if every trade is stored later |
| History chart | Lightweight Charts or an equivalent small library | Handles price series; check its licence and gap display | Plain SVG |
| Service | Rust with Tokio and Axum | Low, predictable memory for many open connections; exact decimals. The workspace already ignores Rust build output and has a Rust toolchain. | Go or current Node.js; this workload fits either |
| Browser push | Server-Sent Events | One-way traffic, ordinary HTTPS, built-in browser support | WebSocket |
| Interface | TypeScript with Vite | One page of nine quotations does not need a large framework | React, if Client already uses it |
| Proxy | Caddy | Automatic TLS and HTTP/2 | Nginx or a cloud load balancer |
| Monitoring | Prometheus, Grafana, Alertmanager | Covers metrics, dashboard and alerts together | Existing Client tools |

**The language is the least certain choice.** Performance does not decide it at this size. If the owning team does not know Rust, choose the language they do know; the rest of this design is unchanged.

## Alternative approaches

| Approach | Why not now |
| --- | --- |
| Customers poll the API | About 1,000 requests/s at 1 s polling and an estimated three times the bandwidth. The snapshot endpoint still supports low-frequency polling. |
| Redis or Kafka between collector and delivery | Adds a component to run without need at 1,000 viewers. Each instance can collect for itself. |
| Store every trade | 35 times more data (about 410 GB a year) to gain only the order of trades within a second. |
| Store only the price shown to viewers | Would miss highs and lows that the 500 ms window skips. |
| Rely on exchange history instead of storing | Availability and retention are outside Client's control, and Indodax offers only minute detail. |
| TimescaleDB from the start | Its compression and summaries are useful, but the volume does not need them yet and some features carry licence terms to review. |
| Separate collector and delivery services | Useful if delivery needs many instances; premature for one. |
| Send every trade | Peak traffic would multiply bandwidth without helping a person reading prices. |
| Best bid and ask | Better for execution, but the agreed definition is last trade. `priceType` leaves room to add it. |

## Architecture decisions and tradeoffs

| # | Decision | Accepted cost | Revisit when |
| --- | --- | --- | --- |
| 1 | Feed health decides status; trade age decides comparison | Two ideas to explain in the interface | Users misread it in testing |
| 2 | Binance and Tokocrypto count as one market | Three exchanges give two comparison points | Their trade IDs stop matching |
| 3 | Convert with the same exchange's rate | Exchanges use slightly different rates | Business adopts an official rate |
| 4 | Send at most two updates a second | Intermediate prices are skipped | Viewers need every trade |
| 5 | Server-Sent Events | No client-to-server messages | Per-user subscriptions are needed |
| 6 | Live state in memory, single process | Brief interruption on restart | Availability must exceed 99.5% |
| 7 | Keep one-second records permanently in PostgreSQL; do not keep single trades | Order of trades within a second is lost | A use needs individual trades |
| 8 | Record inside the existing service | A service outage also stops recording until repair | Lost Indodax second-level detail becomes unacceptable |

Decisions 2 and 3 were agreed on 2026-12-19, as was keeping history permanently. The storage detail and the remaining decisions are proposed. Decision 6 replaces an earlier version that had no database. No established codebase pattern exists to follow or conflict with.

## Security design

| Threat | Control |
| --- | --- |
| Malformed or hostile exchange message | Strict parsing, size limit, positive-price check; reject and count |
| Implausible price | Flag a jump of more than 10% from the previous trade and confirm by REST before publishing |
| Connection exhaustion | Global and per-address limits; generous per-address limit because mobile users share addresses |
| Slow viewers using up memory | Keep only the newest state per viewer; disconnect after 10 s blocked |
| Expensive history queries | Point limit, 2 s query timeout, separate connection pool of 10, stricter rate limit than live endpoints |
| History altered or deleted | Separate least-privilege database accounts, no delete permission, off-site backups |
| Database exposed | Private network only, encrypted connections, password kept in a secret store |
| Exposed operator data | Private port, network restriction, Grafana sign-in |
| Script injection | Render values as text; content security policy |
| Vulnerable dependencies | Locked versions and automated audit in CI |

No exchange trading keys are needed or permitted. Indodax's public token is printed in its documentation, but keep it in configuration so it can be replaced.

## Scalability and performance

- History growth is about 12 GB a year, so ten years is about 120 GB. The database disk alert leaves months to react.
- Exchange traffic does not grow with viewers.
- Each update is encoded once and shared by every viewer.
- Beyond 1,000 viewers, add identical instances behind a load balancer. Each collects independently. Two instances may briefly differ, so a viewer stays on one instance for the life of a connection. Only one instance records at a time, chosen by a PostgreSQL lock. If it fails, another takes over and repairs the gap.
- With several instances behind one outgoing address, REST audit traffic multiplies. At 45 requests a minute per instance (three pairs every 4 s), Indodax's limit of 180 allows three instances with headroom. Binance charges 25 per request, so each instance uses up to 1,125 of its 6,000 per minute. Beyond three instances, share audits or use separate addresses. Tokocrypto's REST limit was not confirmed and must be checked in stage 0.

## Reliability and fault tolerance

| Failure | Response |
| --- | --- |
| Silent connection | Send a ping every 3 s; after 7 s with nothing received, mark stale and reconnect |
| Reconnect | Delays of 1, 2, 4, 8 then 10 s, randomised; 5 s connection timeout |
| Recovery | Subscribe first, then read the latest trade by REST, then mark Current |
| Silent subscription | If a pair is quiet for 4 s, compare with the latest REST trade. If REST is newer and the stream does not catch up in 2 s, mark stale and resubscribe |
| REST audit unavailable | Keep the status; warn operators that cross-checking is off |
| Missed trade | Count the gap and repair history. The newest trade is still correct, so stay Current |
| Database unavailable | Live view continues; records queue on disk, about 35 MB a day, for up to 7 days; history returns `503` |
| Disk queue full | Stop queueing, record a gap, alert urgently, repair later from the exchanges |
| Service crash | Up to a few seconds are unsaved; repaired on restart |
| 24-hour disconnect (Binance, Tokocrypto) | Open a replacement at 23 hours and switch over, ignoring duplicate trade IDs |
| `serverShutdown` notice from Binance | Reconnect immediately |
| Service restart | Viewers reconnect with random delay and receive a new snapshot |

Adapter details that tests must cover:

- **Indodax offsets:** check continuity per message, not per trade.
- **Indodax replay:** treat a gap as filled only when `recovered` is `true`, and send the stored epoch.
- **Indodax audit precision:** REST and stream trades can only be matched by whole-second time, so a lost trade in the same second as a received one goes unnoticed until the next trade.
- **Indodax pings:** use its application-level ping, which was measured working.
- **Indodax history prices:** the JSON holds numbers, not strings. Read them as exact decimals, not floating point.
- **Binance history:** seconds without trades are returned with a trade count of zero. Do not store them.
- **Binance limit:** no more than five client messages a second, including pings.

## Observability

| Signal | Purpose |
| --- | --- |
| Quotation status and seconds since feed confirmation, by exchange and pair | Is each price trustworthy? |
| Last-trade age, by exchange and pair | Quiet market or problem? |
| Reconnects, gaps, rejected messages, audit mismatches, by exchange | What kind of disruption? |
| Exchange timestamp to receipt | Is the exchange or network slow? |
| Receipt to send, as a histogram | Are we meeting the latency target? |
| Viewers connected, updates sent, slow-viewer disconnects | Load and capacity |
| Recording delay, queue size, open gaps, completeness by quotation | Is history being saved? |
| Daily comparison differences | Is saved history correct? |
| Database size, connections, query time, last backup, last restore test | Is the permanent record safe? |
| CPU, memory, network, clock offset | Is the host healthy? |
| Trade-ID match between Binance and Tokocrypto | Is the shared-market label still true? |

The operator dashboard opens with one row per exchange: status, since when, last confirmation, and last recovery. Recent disruptions and service load follow.

| Alert | Condition | First action |
| --- | --- | --- |
| Exchange unavailable | Over 2 min | Check the exchange's status page and our network path |
| All exchanges unavailable | Over 30 s; urgent | Check our own network first |
| Latency target missed | p95 over 1 s for 5 min | Check viewers, CPU and bandwidth |
| Repeated reconnects | Over 5 in 10 min | Review close reasons |
| Shared-market mismatch | 10 min of differing IDs | Product reviews the label |
| Recording delayed | Over 5 min | Check database and queue; Indodax second-level detail is at risk after about 45 min of not collecting |
| Gap not repaired | Over 1 h | Check the exchange history API |
| Backup overdue | No good backup for 26 h | Fix before any other change |
| Database disk | Under 20% free | Extend storage |
| Clock offset | Over 250 ms | Fix time synchronisation |
| Service unreachable | External check fails for 1 min; urgent | Restart or roll back |

## DevOps and deployment architecture

One container for the service, one for the proxy and static files, PostgreSQL, and the monitoring stack. Prefer a managed PostgreSQL service if the chosen host offers one, because this data is permanent. The service needs a persistent disk for its queue. Run monitoring on a separate host in production, so it can report that the service host is down. No cloud provider is assumed.

Before choosing a host, test from that location: all three feeds reachable, latency, and stable connections for 24 hours.

## CI/CD, configuration, and release strategy

- **On each change:** format, lint, unit tests, recorded-message contract tests, dependency audit, container build.
- **Nightly:** a short live check of each exchange's message format. It warns and does not block releases, because exchange outages are not code faults.
- **Configuration:** exchange addresses, pairs, liquidity groups and all time limits, validated at startup.
- **Release:** immutable image to staging, then production. Roll back by redeploying the previous image. Database changes must be additive, so the previous version still works; remove old columns only in a later release.
- **Shutdown:** stop new connections, close streams, exit within 10 s.

## Backup, recovery, and operational ownership

Price history is now a permanent business record. Exchange history could rebuild much of it, but not Indodax at second detail, and not under Client's control.

| Item | Plan (proposed) |
| --- | --- |
| Backups | Nightly full backup plus continuous change logs, encrypted, stored in a different location |
| Maximum loss | 5 minutes of database changes, then repaired from the exchanges where possible |
| Restore time | 4 hours |
| Restore test | Before launch, then every three months, comparing row counts and daily closing prices |
| Retention | Daily backups for 35 days and monthly for 12 months |

Keep configuration, dashboards and alert rules in version control. The live service can be replaced from its image and configuration within 30 minutes, without waiting for a history restore.

Client must name a service owner, an owner for the history data, and an on-call contact before launch.

## Testing strategy

| Criteria | Check |
| --- | --- |
| AC-01 Open the view | All nine quotations appear with exchange, currency, time and status |
| AC-02 Live change | Simulated exchange sends a trade; browser shows it within 1 s at p95 |
| AC-03 Currencies | Known price and rate produce the exact IDR value; with no rate, the original stays visible |
| AC-04 Exchange stops | Block one exchange without closing the connection; only its quotations turn stale within 10 s |
| AC-05 Missed updates | Drop a subscription, skip offsets, return an unrecovered replay; status follows the rules |
| AC-06 Recovery | Restore the exchange; Current with a new time within 30 s |
| AC-07 Many viewers | 1,000 viewers for 30 min at five times the observed peak, including 50 deliberately slow viewers |
| AC-08 Operator view | During a blocked exchange, an operator names the source, start time and recovery from the dashboard alone |
| AC-09 Shared market | Equal Binance and Tokocrypto prices produce one comparison entry |
| AC-10 Quiet market | Healthy feed with no trades for 10 min stays Current and leaves the comparison |
| AC-11 Rate lost | Converted values become unusable; originals are unchanged |
| AC-12 Viewer offline | Cut the viewer's network; the banner appears within 10 s |
| AC-13 Past price | Replay known trades; lookups before, on and between trades return the exact expected price and time |
| AC-14 Gaps | Stop recording for 10 min and for 2 h; each is repaired or labelled with the right detail |
| AC-15 Database down | Stop PostgreSQL for 30 min; live targets still hold, then history matches the replayed trades with no duplicates |
| AC-16 Restore | Restore a backup to an empty host within 4 h and match counts and daily closes |

History tests also cover month boundaries, a restart mid-second, late trades, and conversion when the rate is missing.

Also run a 72-hour soak test against real feeds, covering at least two 24-hour reconnects. Test the interface with keyboard only, a screen reader and a small phone screen.

## Cost estimation

Outgoing data is the main variable cost:

> 1,000 viewers × 2 updates/s × 450 bytes = 0.9 MB/s, or about 2.3 TB over a 30-day month if everyone stays connected.

This is an upper estimate, since real viewers come and go. At an *assumed* $0.09 per GB, it would be about $210 a month, or $0.21 per continuously connected viewer. Hosts that include traffic could cost much less. Compute should fit a small server, subject to the load test. Monitoring, staff time and any data licence are excluded.

History adds about 12 GB of database storage a year, plus backups. Storage itself is inexpensive at this size; a managed database instance and the time spent on restore tests are the larger new costs, and need a hosting quote. Traffic from history requests is not included above.

If cost matters more than speed, a 1-second window halves the bandwidth but puts the latency target at risk.

## Implementation plan

| Stage | Delivers | Done when |
| --- | --- | --- |
| 0. Clear blockers | Data-use review, including permanent storage; feed test from candidate hosts; Tokocrypto REST limit | Legal answer recorded; 24-hour connection test passed |
| 1. Trustworthy data | Adapters, store, states, snapshot API | AC-01, 04, 05, 06 and 10 pass against a simulator and live feeds |
| 2. Start recording | PostgreSQL, recorder, queue, gap repair, backups, and their alerts | AC-14, 15 and 16 pass; an owner responds to alerts; permanent recording begins in production |
| 3. Fair comparison | Conversion, shared markets, comparison | AC-03, 09 and 11 pass |
| 4. Live customer view | Event stream and interface | AC-02 and 12 pass; accessibility checked |
| 5. History view | Summaries, history API, chart | AC-13 passes; lookup speed met on five years of generated data |
| 6. Ready to operate | Dashboard, alerts, deployment, load and soak tests | AC-07 and 08 pass; owner named |
| 7. Controlled launch | Limited audience, then everyone | Two weeks within targets; limits reviewed |

Stage 1 goes first because it carries the main risk. Recording comes next, ahead of any customer screen, because history only exists from the day it begins. Building can start before the legal answer arrives. Permanent recording and public release should wait for it.

### Open risks

- Feed evidence covers minutes to hours on one day, not a stressed market.
- Rights to store data permanently and to redistribute it are unconfirmed.
- Storage growth is estimated from recent activity; busier markets add rows, up to one per second for each quotation (about 48 GB a year at most).
- The host location is unknown, so production access to the exchanges is untested.
- Binance and Tokocrypto may fail together, leaving only Indodax.
