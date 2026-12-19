# System Analysis — Client Real-Time Multi-Exchange Market Data

| Item | Details |
| --- | --- |
| Input | [REQUIREMENTS.md](REQUIREMENTS.md) (draft business requirements) |
| Companion document | [DESIGN.md](DESIGN.md) |
| Status | Draft for review. Targets are **proposed** until the business agrees them. |
| Evidence date | 2026-12-17 (exchange documentation and public symbol lists checked on this date) |
| Skills applied | senior-problem-solving, systems-analysis-design, with backend-engineering, data-engineering, devops-reliability, software-qa, and defensive-cybersecurity checks |

Evidence labels used in this document:

- **Verified** — confirmed from an exchange's official documentation or a live public API response on the evidence date.
- **Assumption** — a reasonable, reversible working assumption made because the requirement owner has not decided yet. Listed in [Constraints and Assumptions](#constraints-and-assumptions).
- **Proposed** — a target or decision Client has not yet agreed.
- **To verify** — a fact that affects the design and must be checked by the experiment in [DESIGN.md § Implementation Plan](DESIGN.md#implementation-plan).

## Background

Anonymous Client gives customers one place to see cryptocurrency prices across exchanges. The first release covers Bitcoin (BTC) and Tether (USDT) on three exchanges: Indodax, Binance, and Tokocrypto. Prices move constantly with trading. A view that refreshes only on request, or that the customer assembles by checking three apps, goes out of date between checks.

The reference concept, live updates with missed-message detection and recovery, comes from the Coinbase Exchange WebSocket feed. Client must apply it to three exchanges whose feeds work differently.

## Problem Statement

Client customers cannot currently rely on one view that (a) stays current while they watch it, (b) compares the same asset in the same currency across exchanges, and (c) tells them honestly when an exchange's price may be outdated. The system must keep prices for **9 candidate markets** (3 exchanges × 3 pairs) current within an agreed freshness target. It must label each quotation's freshness and its exchange's availability, keep serving healthy exchanges when one fails, and do this at a cost that scales sustainably with the number of simultaneous viewers.

The hardest part is **trust**, not moving data. A price that looks current but is not is worse than a price clearly marked as old. Most of the design effort therefore goes into detecting and communicating freshness correctly.

## Business Objectives

| ID | Objective (from REQUIREMENTS §4) | How this analysis makes it measurable |
| --- | --- | --- |
| BO-1 | Single view of BTC and USDT across three exchanges | All 9 markets that pass verification appear in one snapshot (AC-01) |
| BO-2 | Prices current within an agreed freshness target | Update latency and freshness SLOs (see [Success Metrics](#success-metrics-and-quality-targets)) |
| BO-3 | Meaningful cross-exchange comparison | Same asset, price definition, and currency. Conversions carry their rate and time. |
| BO-4 | Service continues during single-exchange disruption | Failure isolation per exchange (AC-04) |
| BO-5 | Transparent freshness, availability, and recovery | Status model with detection and recovery time targets |
| BO-6 | Growth in simultaneous consumers at sustainable cost | Capacity target and cost per connected-customer-hour |

## Stakeholders and User Personas

| Stakeholder | Interest | Decisions they own |
| --- | --- | --- |
| Customer (retail viewer) | See where BTC and USDT trade now, with prices they can trust | — |
| Trader | Compare equivalent prices quickly and spot price differences | — |
| Client operator / SRE | Detect, diagnose, and confirm recovery from exchange disruptions | Alert thresholds, runbooks |
| Client product owner | Customer experience, freshness promise, feature scope | Price definition, pairs, targets |
| Client finance / management | Operating cost per customer | Budget, cost targets |
| Client legal / compliance | Rights to redistribute exchange data; regulatory presentation of prices | Data licensing, disclaimers |
| Engineering team | Build and run the system | Stack, architecture within agreed targets |
| Exchanges (external) | Fair use of their public APIs | Rate limits, terms, IP bans |

Personas:

- **Rina, retail customer (mobile, mostly).** Opens the app a few times a day to see whether BTC is cheaper on one exchange. She needs plain IDR prices and an obvious "may be outdated" signal. She will not read timestamps unless something looks wrong.
- **Budi, active trader (desktop and mobile).** Watches for minutes at a time and compares Binance BTC/USDT with Indodax BTC/IDR. He needs fast updates, the conversion rate used, and the exact last-update time.
- **Sari, operator.** Gets paged when an exchange feed degrades. She needs to answer within minutes: which exchange, since when, how stale, is it us or them, and has it recovered?

## Current System Analysis

### Current customer workflow (baseline)

No real-time aggregation system exists yet, so the baseline is the customer's manual workflow and the request-and-refresh behaviour described in the requirements.

```mermaid
flowchart LR
    C[Customer] -->|open app / refresh| I[Indodax app]
    C -->|open app / refresh| B[Binance app]
    C -->|open app / refresh| T[Tokocrypto app]
    C -->|mental arithmetic: USDT→IDR| X{Compare}
    X -->|prices already moved| C
```

| Baseline pain | Observed in requirements | Consequence |
| --- | --- | --- |
| Prices change between requests | §2, §3 scenario: cheapest exchange changes within 5 s | Customer acts on stale information |
| Prices spread across three apps | §2 | Comparison takes time, and the prices go stale while the customer compares |
| Different quote currencies | §2, §7 | Customer compares USDT prices with IDR prices incorrectly |
| No signal when an exchange stops updating | §2 | An old price looks current |
| Repeated polling by many customers | §2 | Cost grows with requests, not with market changes |

### Source system analysis (the three exchanges)

These are the systems Client depends on, so their behaviour is the "current system" the design must accept.

**Market availability (Verified, live public APIs on 2026-12-17):**

| Pair | Indodax (`/api/pairs`) | Binance (`exchangeInfo`) | Tokocrypto (`/open/v1/common/symbols`) |
| --- | --- | --- | --- |
| BTC/IDR | `btcidr` ✔ | `BTCIDR` ✔ `TRADING` | `BTC_IDR` ✔ type 1 |
| BTC/USDT | `btcusdt` ✔ | `BTCUSDT` ✔ `TRADING` | `BTC_USDT` ✔ type 1 |
| USDT/IDR | `usdtidr` ✔ | `USDTIDR` ✔ `TRADING` | `USDT_IDR` ✔ type 1 |

**Important finding:** all three exchanges list **BTC/IDR directly**, including Binance (BTC/IDR has been listed since late 2025). The business scenario in REQUIREMENTS §3, which compares BTC in Rupiah across all three, can therefore use **native IDR quotes without any currency conversion**. Conversion (FR-04) is still needed to compare USDT-quoted markets (BTC/USDT) with IDR markets. It is not on the critical path of the main scenario. This lowers the risk of the core use case.

**Market-data interface capabilities (Verified from official docs unless marked):**

| Capability | Indodax | Binance | Tokocrypto (type 1 symbols) |
| --- | --- | --- | --- |
| Streaming protocol | WebSocket (Centrifugo-style), `wss://ws3.indodax.com/ws/`, static public token | WebSocket, `wss://stream.binance.com:9443`, market-data-only `wss://data-stream.binance.vision` | WebSocket, `wss://stream-cloud.tokocrypto.site/stream` (Binance-compatible message format) |
| Trade stream (last price) | `market:trade-activity-<pair>` — row carries **sequence number**, epoch **seconds** | `<sym>@trade` — trade id `t`, trade time `T` (ms) | `<sym>@trade` — trade id, trade time |
| Periodic ticker (data heartbeat) | `market:summary-24h` (cadence **to verify**) | `<sym>@ticker` every 1000 ms with last price `c`, last trade id `L` | `<sym>@miniTicker` every 1000 ms |
| Best bid/ask stream | Order book channel only, **no sequence number** | `<sym>@bookTicker` (update id `u`, **no event time**) | **No** bookTicker. Partial depth `@depth5` only |
| Gap detection | Per-channel `offset` + resubscribe with `recover: true, offset` (boundary inclusive or exclusive is **to verify**) | Trade ids; depth `U`/`u` sequencing (documented procedure) | Depth `U`/`u` sequencing (documented procedure) |
| Keepalive | Client sends `{"method":7}` ping. No server heartbeat described. | Server ping every 20 s; disconnect if no pong within 60 s | Server ping every 3 min; disconnect if no pong within 10 min |
| Forced disconnects | "Internal rebalancing" disconnects; close reason has a `reconnect` flag | 24 h connection lifetime; `serverShutdown` event before shutdown | 24 h connection lifetime |
| Connection limits | Not documented | 5 inbound msgs/s per connection, 1024 streams per connection, 300 connects per 5 min per IP | Not numerically documented; per-IP weights; 429 then 418 bans |
| REST fallback for reconciliation | `/api/ticker/{pair}`, `/api/trades/{pair}`, `/api/depth/{pair}`; **180 req/min** | `/api/v3/ticker/*`, `/api/v3/trades`, `/api/v3/depth`; 6000 weight/min per IP | `.site/api/v3/trades`, `.site/api/v3/depth`; **no ticker endpoint** |
| Timestamp precision | Seconds (WebSocket) | Milliseconds (microseconds optional) | Milliseconds |
| Redistribution terms in API docs | None stated | Not reviewed | None stated |

Consequences for the analysis:

1. **Price definition.** The latest traded price is available consistently across all three exchanges, each with a monotonic identifier. Best bid/ask is not: Tokocrypto has no bookTicker, Indodax's order book has no sequence number, and Binance's bookTicker has no timestamp. This supports the proposed "latest traded price" for release 1 (see Open Decision OD-1).
2. **Quote age is not the same as feed health.** Low-volume markets (likely Indodax `btcusdt` and others, **to verify**) can go long periods without a trade while the feed is healthy. Freshness must therefore come from **feed liveness and data continuity**, with the last-trade age shown as a separate fact. Without this separation, healthy quiet markets will be falsely flagged stale.
3. **Each exchange needs its own adapter.** Gap detection, keepalive, and recovery mechanisms all differ. A Binance-compatible adapter can cover both Binance and Tokocrypto type 1 symbols, with separate configuration.
4. **Scheduled disconnects are normal.** Binance and Tokocrypto close connections every 24 h, and Indodax rebalances. Reconnecting must be routine and must not, by itself, mark a market as stale.
5. **Timestamps differ in precision.** Indodax gives seconds. End-to-end latency measured from source time is accurate only to ±1 s for Indodax.
6. **Possible correlated failure (to verify).** Tokocrypto type 1 symbols use the Binance protocol and are labelled "MBX" symbols. The docs do not say whether they share infrastructure with Binance. If they do, a single incident could make two of three exchanges unavailable at once. The design treats them as independent failure domains but must show correlated outages honestly.

## Functional Requirements

The business requirements are refined into testable statements. Each traces to its source and to the design.

| ID | Requirement | Source | Priority |
| --- | --- | --- | --- |
| FR-01.1 | Ingest latest traded price for each enabled market (default: 9 markets in the verified table) | FR-01, §7 | Must |
| FR-01.2 | Market list is configuration. Enabling or disabling a market (for example, delisting) requires no code change. | FR-01, §7 "subject to availability" | Must |
| FR-02.1 | Every quotation carries exchange, base asset, quote currency, price definition, price (exact decimal), source event time, Client receive time, source sequence/version, and status | FR-02, §7 | Must |
| FR-03.1 | Customers subscribed to a market receive changes without polling, within the update-latency target | FR-03, AC-02 | Must |
| FR-03.2 | A new or reconnecting subscriber receives a full current snapshot before incremental updates | AC-01, AC-05 | Must |
| FR-04.1 | Provide converted IDR values for USDT-quoted markets using a published reference USDT/IDR rate | FR-04, §7 | Must |
| FR-04.2 | A converted value retains the original quotation, rate, rate method, rate inputs, and rate time; it is marked stale/unavailable when the rate is | FR-04, §7, AC-03 | Must |
| FR-05.1 | Comparison groups markets by (asset, price definition, currency). It shows the spread between the lowest and highest **current** quotes and excludes stale or unavailable quotes from "best price" claims. | FR-05, §7 | Must |
| FR-06.1 | Each quotation has status `current`, `stale`, or `unavailable` from one documented freshness policy, with a machine-readable reason | FR-06, §7 | Must |
| FR-06.2 | Last-known price stays visible when stale or unavailable, with its last-update time | §7 | Must |
| FR-07.1 | Each exchange has an availability status independent of the others; one exchange's failure does not delay or degrade other exchanges' quotes | FR-07, AC-04 | Must |
| FR-08.1 | Detect disconnects, silent feeds, and sequence/offset gaps; resynchronise from snapshot or REST before marking quotes current again | FR-08, AC-05, AC-06 | Must |
| FR-09.1 | Operators can see per-exchange connection state, last message age, gaps, resyncs, status history, and recovery time | FR-09, AC-08 | Must |
| FR-09.2 | Status transitions are recorded as queryable events with timestamps and reasons | AC-08 | Should |
| FR-10 | Customer-facing market view (web/mobile UI) consumes the API | §5 stories | Out of this design's scope: client teams. API contract provided. |

## Non-Functional Requirements

| ID | Attribute | Requirement (targets in [Success Metrics](#success-metrics-and-quality-targets)) |
| --- | --- | --- |
| NFR-01 | Latency | Customer-visible update within the update-latency target for current quotes |
| NFR-02 | Freshness correctness | No quotation displays `current` while its feed has been silent beyond the stale threshold (a **correctness invariant**, not a percentile) |
| NFR-03 | Detection and recovery | Degradation visible within detection target. Recovery to `current` within recovery target after the source is healthy. |
| NFR-04 | Availability | Client platform availability separate from exchange-caused unavailability, so each can be measured and owned |
| NFR-05 | Isolation | Per-exchange failure isolation. Slow customers do not delay other customers. |
| NFR-06 | Capacity | Design-point simultaneous connections served within latency target, with 2× headroom tested |
| NFR-07 | Cost | Cost per connected-customer-hour tracked and bounded. Main cost lever (update cadence) is configurable. |
| NFR-08 | Data integrity | Exact decimal arithmetic; no floating-point price storage; monotonic per-market versions; idempotent ingestion |
| NFR-09 | Security | TLS everywhere; abuse protection on public endpoints; no exchange trading credentials in the system |
| NFR-10 | Exchange fair use | Stay within documented exchange rate limits with margin. Back off on 429, 418, and 403. |
| NFR-11 | Observability | Every FR-09 question answerable from metrics, logs, and status events without SSH access |
| NFR-12 | Maintainability | Adding an exchange or pair is an adapter plus configuration, without changing the delivery layer or client contract |

## Operating Environment and Workload

### Source-side workload

| Dimension | Value | Status |
| --- | --- | --- |
| Exchanges × pairs | 3 × 3 = 9 markets | Verified listing |
| Upstream connections | 1 to 3 per exchange per ingest replica (for example, Binance: one combined stream for 3 symbols × 2 streams) | Design estimate |
| Upstream message rate | Busiest market (Binance BTCUSDT trades) can reach tens to hundreds of messages per second at peaks. Indodax/Tokocrypto IDR markets are likely much lower. | **To verify** (experiment E-1) |
| Trade sparsity | Longest gap between trades per market (drives the "quiet but healthy" case) | **To verify** (E-1) |
| REST reconciliation load | 9 markets every 30 s ≈ 18 req/min total, ≤ 6 req/min per exchange (Indodax limit 180/min) | Design estimate |

Upstream volume is small. The real load is **fan-out** to customers.

### Consumer-side workload (Assumption A-3 until confirmed)

| Dimension | Launch | 12-month design point | Stress test |
| --- | --- | --- | --- |
| Peak simultaneous connections | 1,000 | 10,000 | 20,000 (2× headroom) |
| Average-to-peak concurrency ratio | 0.3 | 0.3 | — |
| Markets per connection | 9 (all) | 9 | 9 |
| Client platforms | Mobile app and web | Same | — |

Each customer receives updates at a **conflated cadence**: at most one frame per interval, containing only changed markets. Fan-out cost therefore scales with *connections × cadence*, not with upstream trade volume. Sizing is in [DESIGN.md § Scalability and Performance](DESIGN.md#scalability-and-performance).

### Hosting environment (Assumption A-5)

Assumed: a single cloud region close to Indonesian customers (reference: AWS Asia Pacific (Jakarta) `ap-southeast-3`), containers, and no shared data store (state is held in memory by each service node). Binance and Tokocrypto endpoints are outside Indonesia. Their network latency to Jakarta is expected to be tens of milliseconds to roughly 100 ms (**to verify**, E-1), well within a seconds-level freshness budget.

## Constraints and Assumptions

### Constraints (fixed)

| ID | Constraint | Source |
| --- | --- | --- |
| C-1 | Only public market data. No trading, accounts, custody, history analytics, or full order-book depth. | REQUIREMENTS §10 |
| C-2 | Exchange protocols, limits, and forced disconnects are outside Client's control | Verified docs |
| C-3 | Every quotation identifies its exchange and pair. Conversions keep their originals. | §7 |
| C-4 | Last-known price may remain visible only when clearly marked | §7 |

### Assumptions (reversible; the user asked engineering to proceed on judgment)

| ID | Assumption | Why this default | Changes if wrong |
| --- | --- | --- | --- |
| A-1 | Price definition = **latest traded price** for release 1 | Proposed in §7; only definition uniformly available with sequence ids across all 3 exchanges | Bid/ask needs depth-based adapters for Tokocrypto/Indodax; moderate design change in adapters only |
| A-2 | Common comparison currency = **IDR**. Reference USDT/IDR = **median of current USDT/IDR last prices across independent sources**. Binance and Tokocrypto publish the same trades and count as one (decided 2026-12-18). | One consistent rate for all comparisons (§7 "same quotation currency") with no external FX dependency; with two independent sources, the median is their mean and does not resist an outlier | Using an external FX provider adds a vendor and a contract; using a per-exchange rate changes the comparison semantics |
| A-3 | Consumer workload as in the table above | No figures provided | Capacity and cost scale linearly. The architecture holds to about 20 nodes (roughly 10× the design point) before exchange per-IP limits require a shared ingest tier. |
| A-4 | Customers are authenticated Client users. Anonymous access is limited (snapshot only). | Abuse protection and per-user limits | If fully public, stronger edge rate limiting and a CDN-served snapshot are needed |
| A-5 | Single region, reference AWS Jakarta, containerised, no shared data store | Customer proximity; small ops footprint | Another cloud needs equivalent primitives only (load balancer that streams HTTP responses without buffering, static egress IPs) |
| A-6 | Services written in **Rust** (Tokio), chosen by the requester on 2026-12-17. Assumes at least one engineer with production async Rust experience. | Lowest memory and tail latency for streaming fan-out, which lets one process handle ingest, state, and delivery; typed parsing of exchange messages | Without Rust experience, delivery slows; Go is the fallback with the same architecture |
| A-7 | Client legal confirms redistribution rights before public launch | No terms found in API docs | Blocking for launch, not for build |

## Existing Solutions

| Option | Description | Fit | Verdict |
| --- | --- | --- | --- |
| Keep current (request/refresh) | Customers poll or refresh; server fetches REST on demand | Cost grows with requests; freshness bounded by refresh; no gap or availability semantics | Rejected: fails FR-03, FR-06 and the cost goal |
| Server-side REST polling + push | Poll each exchange's REST every N seconds, push changes to clients | Simple, but freshness ≥ poll interval. Indodax 180 req/min caps poll rate. Rate-limit and ban risk at higher cadence. | Kept as **fallback/reconciliation path only** |
| Unified library (for example, CCXT/CCXT Pro) | Open-source exchange abstraction | Useful for REST normalisation. Third-party reports say WebSocket support for Indodax is not implemented. Adds an abstraction over the exact freshness and gap semantics Client must own. | Optional for REST reconciliation; **not** for streaming core |
| Third-party aggregated market-data vendor | Buy normalised feeds | Coverage of Indodax/Tokocrypto IDR pairs, latency, and redistribution terms unknown. Recurring cost. Freshness semantics owned by the vendor, not Client. | Not recommended for the core product. Could be a secondary FX/reference source later. |
| **Build: shared-nothing streaming nodes** | Each node runs per-exchange WebSocket adapters, owns freshness state in memory, and pushes conflated Server-Sent Events to its customers | Meets every FR. Client owns the trust semantics, which is the product's differentiator. | **Recommended** (detailed in DESIGN.md) |

## Feasibility Analysis

| Dimension | Assessment | Evidence |
| --- | --- | --- |
| Technical | **Feasible.** All 9 markets exist. All 3 exchanges offer public WebSocket trade streams and REST fallbacks. Gap and continuity signals exist on each, in different forms. | Verified tables above |
| Operational | **Feasible, with a small team.** The source workload is small. The main operational work is per-exchange behaviour (scheduled disconnects, bans) and fan-out capacity. Needs on-call ownership and runbooks. | Design § Operational ownership |
| Economic | **Feasible.** Compute is modest. Network egress to customers dominates cost and is controlled by update cadence and subscription filtering. | Design § Cost Estimation (estimates, not measured) |
| Schedule | MVP in roughly 6–8 engineer-weeks after a 1-week feed experiment (estimate; team size unknown) | Design § Implementation Plan |
| Legal / compliance | **Open.** No redistribution terms found in the API docs of Indodax or Tokocrypto. Binance terms not reviewed. Must be cleared before public launch. | OD-5 |

## Risk Analysis

| ID | Risk | Likelihood | Impact | Mitigation | Owner |
| --- | --- | --- | --- | --- | --- |
| R-1 | Quiet-but-healthy markets falsely shown stale (or truly stale shown current) | High if freshness = trade age | High (trust) | Freshness from feed liveness + continuity; trade age shown separately (D-2) | Engineering |
| R-2 | Exchange changes API, host, or token (for example, Indodax static token, `ws3` vs `indodax.com` host) | Medium | High for that exchange | Adapter isolation, contract canary tests, config-driven endpoints, alert on schema errors | Engineering |
| R-3 | IP rate-limit ban (HTTP 418) from aggressive reconnects or REST | Medium | High (exchange dark for minutes to days) | Exponential backoff with jitter; honour `Retry-After`; connect-attempt budget; static egress IP per replica known to ops | Engineering / Ops |
| R-4 | Correlated Binance + Tokocrypto outage | Unknown (to verify) | Medium | Independent status per exchange; honest UI; operator view distinguishes "2 exchanges down" | Product / Engineering |
| R-5 | Reference USDT/IDR rate wrong when only one source is current | Medium | Medium | Rate status `single_source`; converted value flagged; never fabricate | Product |
| R-6 | Fan-out egress cost grows faster than revenue | Medium | Medium | Configurable cadence, subscription filtering, compression, pause when app backgrounded, cost per customer-hour metric | Engineering / Finance |
| R-7 | Slow or malicious clients exhaust node memory | Medium | High | Shared encoded events, lag → snapshot, write timeouts, no unbounded buffers, connection and subscription limits, WAF | Engineering |
| R-8 | Redistribution not permitted by an exchange | Unknown | Blocking for that exchange | Legal review before launch (OD-5); per-exchange enable flag | Legal |
| R-9 | Customer misreads a converted price as native | Medium | Medium | API marks `converted: true` with rate; UI guideline | Product / Client teams |
| R-10 | Clock skew corrupts freshness decisions | Low | High | Freshness computed only from each node's monotonic clock; wall-clock time is display-only; exchange timestamps never decide freshness | Engineering |
| R-11 | Nodes briefly disagree on a market's status during exchange degradation | Medium | Low | Each customer sees one node per stream; divergence measured (p95 ≤ 5 s target) and alerted when it persists, which also flags node-local faults | Engineering |

## Success Metrics and Quality Targets

All numeric targets are **proposed** (REQUIREMENTS §9 lists them as TBD) and must be agreed by the product owner. They are derived from the §3 scenario: the cheapest exchange can change within 5 s, so customers must see a change within a small fraction of that.

| Requirement or outcome | Metric and unit | Baseline or assumption | Target or budget (proposed) | Workload or time window | Measurement method | Evidence status |
| --- | --- | --- | --- | --- | --- | --- |
| BO-2 / AC-02 | Update latency: Client receive → customer frame sent (s) | No system | p95 ≤ 1.0 s, p99 ≤ 2.0 s | Design point, rolling 5 min | Node histogram (`received_at` carried in each update) | Proposed; planned load test |
| BO-2 | End-to-end latency: exchange event time → customer frame sent (s) | — | p95 ≤ 2.0 s for Binance/Tokocrypto; Indodax measured with ±1 s precision | Rolling 1 h | Histogram from source time; synthetic client probe | Proposed; planned |
| FR-06 / NFR-02 | Freshness correctness: quotes shown `current` with feed silent > stale threshold | — | **0** (invariant) | Continuous | Property tests + production audit metric | Proposed |
| AC-04 | Disruption detection time: last valid feed message → `stale` delivered to customers (s) | — | ≤ 10 s (stale threshold 5 s + evaluation 1 s + delivery) | Per incident | Fault-injection tests; incident timelines | Proposed; planned |
| AC-04 | Unavailable threshold (s) | — | 30 s of silence or confirmed disconnect without recovery | Per incident | Same | Proposed |
| AC-06 | Recovery time: source healthy → quotes `current` again (s) | — | p95 ≤ 30 s | Per incident | Status event timeline | Proposed |
| BO-4 | Market data availability: % of time each enabled market is `current` | Exchange-caused downtime included | ≥ 99.5 % per market per month (reported separately: exchange-caused vs market-caused) | Monthly | Status-time accounting from status events | Proposed |
| NFR-04 | Platform availability: snapshot API + stream accept success (%) | — | ≥ 99.9 % monthly | Monthly | Load balancer and synthetic probes | Proposed |
| BO-6 / AC-07 | Customer capacity at latency target (connections) | A-3 | 10,000 sustained; 20,000 in test with p95 ≤ 1 s | 1 h soak | Load test | Proposed; planned |
| BO-6 | Cost per connected-customer-hour (IDR or USD) | — | Track from day 1. Budget to be set by finance after the first month's data. | Monthly | Cloud bill ÷ connection-hours | Proposed; estimate in DESIGN |
| NFR-10 | Exchange rate-limit incidents (429/418/403) | — | 0 bans (418) per month | Monthly | Adapter metrics | Proposed |

## Acceptance Criteria

The REQUIREMENTS acceptance criteria are refined with proposed thresholds and observable checks. Test design is in [DESIGN.md § Testing Strategy](DESIGN.md#testing-strategy).

| ID | Given / When | Then (observable) |
| --- | --- | --- |
| AC-01 | A customer opens the market stream for all markets | Within 2 s, receives a snapshot of every enabled market: exchange, base, quote, price definition, price, source time, receive time, status, and exchange status |
| AC-02 | A new trade arrives on Binance BTCIDR | The subscribed customer receives the new price within the update-latency target (p95 ≤ 1 s from receipt) |
| AC-03a | Binance BTC/USDT and Indodax BTC/IDR are both current and ≥ 2 USDT/IDR sources are current | BTC/USDT is shown with a converted IDR value, the reference rate, its method (`median`), inputs, and rate time |
| AC-03b | All USDT/IDR sources are stale or unavailable | Converted value is marked `unavailable` (or `stale` with its rate time). The original USDT price is still shown. The comparison indicates conversion is unavailable. |
| AC-04 | Indodax feed stops sending (silence injected) | Within 10 s Indodax quotes are `stale` (reason `feed_silent`). After 30 s they are `unavailable`. Binance and Tokocrypto quotes stay `current` with unchanged latency. |
| AC-05 | A sequence or offset gap is detected, or a connection drops | Affected market becomes `stale` (reason `gap_detected` / `disconnected`) until resync completes. Customers see the degraded status. |
| AC-05b | A scheduled 24 h disconnect (Binance) occurs | Make-before-break reconnection; quotes do **not** go stale |
| AC-06 | The interrupted exchange recovers | After resync (REST reconciliation + first live message), quotes return to `current` with new timestamps within 30 s (p95) |
| AC-07 | 10,000 clients follow all markets (20,000 in stress) | p95 update latency ≤ 1 s. Within one stream, no client receives an older version after a newer one. |
| AC-08 | Operator investigates an incident | The ops API/dashboard shows affected exchange, connection state, last message age, status timeline with reasons, and recovery time, without log-diving on hosts |
| AC-09 (new) | A quiet market has no trades for 10 minutes while its feed is healthy | Status remains `current`; `last_trade_age` is shown separately |

## Conclusion

The requirements are **feasible** and the core scenario is lower-risk than it first appeared: all three exchanges list BTC/IDR natively, so the main comparison needs no currency conversion. The main engineering risk is **freshness truthfulness**: separating "this market has not traded" from "we have stopped hearing from this exchange", across three feeds with different continuity signals. The recommended approach is a single Rust service deployed as independent, shared-nothing nodes. Each node runs per-exchange streaming adapters with redundant connections, judges freshness itself, and pushes conflated Server-Sent Events to its own customers. The design is in [DESIGN.md](DESIGN.md).

### Open decisions

| ID | Decision | Recommended default (in use until decided) | Owner | Needed by |
| --- | --- | --- | --- | --- |
| OD-1 | Price definition | Latest traded price (A-1) | Product owner | Before build phase 1 |
| OD-2 | Reference currency and USDT/IDR rate method | IDR; median of current independent USDT/IDR sources (A-2). Decided 2026-12-18: Binance and Tokocrypto count as one source | Product owner | Before build phase 1 |
| OD-3 | Pairs per exchange | All 9 verified markets | Product owner | Before launch |
| OD-4 | Freshness, latency, availability, capacity targets | Proposed values above | Product owner + Engineering | After experiment E-1 |
| OD-5 | Redistribution rights for each exchange's data | Hold public launch until cleared | Legal | Before public launch |
| OD-6 | Consumer workload and authentication model | A-3, A-4 | Product owner | Before load test |
| OD-7 | Hosting platform and team stack | Stack: **Rust** (decided by requester 2026-12-17; confirm team experience). Hosting: A-5. | CTO / Engineering lead | Before build phase 1 |

### Sources

- [Indodax market data WebSocket docs](https://raw.githubusercontent.com/btcid/indodax-official-api-docs/master/Marketdata-websocket.md) and [public REST docs](https://raw.githubusercontent.com/btcid/indodax-official-api-docs/master/Public-RestAPI.md)
- [Binance Spot WebSocket streams](https://developers.binance.com/en/docs/products/spot/web-socket-streams) and [general REST information](https://developers.binance.com/en/docs/products/spot/rest-api)
- [Tokocrypto API documentation](https://www.tokocrypto.com/apidocs/) (changelog up to 2026-06-05)
- Live checks on 2026-12-17: `https://api.binance.com/api/v3/exchangeInfo`, `https://www.tokocrypto.com/open/v1/common/symbols`, `https://indodax.com/api/pairs`
- [Coinbase Exchange WebSocket channels](https://docs.cdp.coinbase.com/exchange/websocket-feed/channels) (conceptual reference from REQUIREMENTS)
