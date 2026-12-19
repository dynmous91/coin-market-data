# Market Data

One live view of BTC and USDT prices on Indodax, Binance, and Tokocrypto that says honestly when a price may be outdated.

> **Status:** development build of phases 1 and 2 of [DESIGN.md](DESIGN.md) (ingest, state, delivery, API). Nothing is deployed. Cloud infrastructure, CI/CD, dashboards, and alerts are not part of this build. See [Not done yet](#not-done-yet).

## Contents

- [The problem](#the-problem) · [The solution](#the-solution) · [Getting started](#getting-started) · [Demo: an exchange goes silent](#demo-an-exchange-goes-silent)
- [How it works](#how-it-works) · [API](#api) · [Configuration](#configuration) · [Testing](#testing)
- [What the live feeds taught us](#what-the-live-feeds-taught-us) · [Results](#results) · [Engineering decisions](#engineering-decisions) · [Not done yet](#not-done-yet)

## The problem

Customers compare prices across three exchanges by hand. Prices move while they compare, quotes come in different currencies, and nothing tells them when an exchange has stopped updating. A price that looks current but is not is worse than one marked as old. [REQUIREMENTS.md](REQUIREMENTS.md) has the business case and [ANALYSIS.md](ANALYSIS.md) the analysis.

## The solution

A single Rust service, the **market node**, that connects to every exchange, keeps market state in memory, and streams changes to customers.

| Capability | Benefit |
| --- | --- |
| Nine markets in one stream | BTC/IDR, BTC/USDT, and USDT/IDR on three exchanges |
| `current`, `stale`, or `unavailable` on every price, with a reason | Customers know what to trust. The last price stays visible, marked. |
| Freshness judged by the feed, not by the last trade | A quiet market is not mistaken for a broken one |
| USDT prices converted to IDR with the rate, its inputs, and its time | Like-for-like comparison without hiding the original price |
| Comparison over current prices only | A stale price is never presented as the lowest |
| Two connections per exchange | Planned and single disconnects are invisible to customers |
| Operator API and metrics | Which exchange, since when, why, and when it recovered |

## Getting started

You need Rust 1.89 or later. There is no database or other service to run.

Start the simulated exchanges in one terminal:

```bash
cargo run --release --bin exchange-sim
```

Start the node in another. It reports ready in about two seconds:

```bash
cargo run --release -- config/sim.toml
```

Watch the stream:

```bash
curl -N "http://localhost:8090/v1/stream?convert=IDR"
```

To use the **real exchanges** instead of the simulator (read-only public data, no keys needed):

```bash
cargo run --release -- config/live.toml
```

## Demo: an exchange goes silent

With the simulator and node running, silence Indodax. Its connections stay open but carry no data:

```bash
curl -X POST http://localhost:8091/sim/indodax/silence
```

After about 9 seconds it is `stale`, after 30 `unavailable`. Binance and Tokocrypto stay `current`:

```bash
curl http://localhost:8090/v1/exchanges
```

Bring it back:

```bash
curl -X POST http://localhost:8091/sim/indodax/restore
```

Read the incident as an operator:

```bash
curl "http://localhost:9090/ops/v1/events?scope=exchange&id=indodax"
```

Timeline from an actual run:

```text
02:12:58.910  current     -> stale        feed_silent
02:13:20.906  stale       -> unavailable  feed_silent
02:13:23.325  unavailable -> current      recovered
```

Other faults: `kill-one`, `kill-all`, `refuse`, `fail-rest`, and `outage` (the last three accept `?status=418`). `restore` undoes them.

## How it works

```mermaid
flowchart LR
    subgraph X["exchange/ (one per exchange, isolated)"]
        C1["connection 1"]
        C2["connection 2"]
        R["REST reconciler"]
    end
    S["state/<br/>single owner of all quotes<br/>judges freshness every 1 s"]
    D["delivery/<br/>one update per 500 ms<br/>encoded once"]
    P["api/<br/>SSE · REST"]
    O["api/ops<br/>events · metrics"]
    C1 & C2 & R --> S --> D --> P
    S --> O
```

**A price is `current` only if** at least one connection to its exchange has received data within the liveness window *and* is free of gaps for that market. Trade age is never considered.

| Exchange | How a missed trade is noticed | How it is repaired |
| --- | --- | --- |
| Binance | Trade ids must be contiguous, and the ticker's last trade id must be known within 2 s | REST latest trade |
| Tokocrypto | Trade ids must be contiguous, and the mini ticker's price must match a recent trade within 2 s | REST latest trade |
| Indodax | Channel offsets must increase by one | Channel history, or REST if there is none |
| All | REST is compared with the stream every 30 s per market | Both connections resync |

### Project structure

```text
config/           live.toml (real exchanges), sim.toml (simulator)
src/
  main.rs         starts a node, handles shutdown signals
  node.rs         wiring, readiness, config reload, graceful drain
  config.rs       settings and validation
  market.rs       domain types: market, trade, status, reason
  exchange/       sessions, supervision, rate limits, one protocol file per venue
  state/          freshness state machine (pure), reference rate, comparison
  delivery/       conflation and the customer wire format
  api/            public API, operator API, authentication, stream limits
  sim.rs          simulated exchanges with fault injection
  bin/            exchange-sim, loadgen
tests/            acceptance tests over real sockets
```

## API

Public API, `localhost:8090`:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/stream?markets=*&convert=IDR` | Server-Sent Events: `snapshot`, then `update` events |
| `GET /v1/snapshot?markets=*&convert=IDR` | The same snapshot once, as JSON |
| `GET /v1/markets`, `GET /v1/exchanges` | Market list, exchange status |

`markets` is `*` or a comma-separated list such as `binance:BTC-IDR,indodax:BTC-IDR`. Errors use `application/problem+json`.

Operator API, `localhost:9090`. Never expose it publicly:

| Endpoint | Purpose |
| --- | --- |
| `GET /ops/v1/feeds` | Each connection: state, age of last data, gaps, rate-limit budget |
| `GET /ops/v1/events?scope=exchange&id=indodax&since=…` | Status changes, newest first. Scopes: `market`, `exchange`, `rate`, `connection`, `node` |
| `GET /metrics`, `/readyz`, `/healthz` | Prometheus metrics and probes |

### Stream contract for client teams

The contract in [DESIGN.md § API Design](DESIGN.md#api-design) applies. A real update from the live feeds:

```text
event: update
data: {"seq":4,"q":{"binance:BTC-USDT":{"p":"45355.56","v":7047199088,"t":1797558273321}},"c":{"binance:BTC-USDT":{"cv":"836855438"}}}
```

Details the design left open:

- `fx` carries reference rate changes: value `v`, time `t`, inputs `i`, status `s`, reason `r`.
- In `c`, `s` appears when the status of a converted value changes. `cv` is `null` while there is no usable rate.
- `comparison` is only in snapshots. After an update, recompute it from members whose status is `current`.
- `version` is `null` until Indodax streams a first trade, because its REST ids cannot be compared with its stream.
- `recovered` is shown for 60 s after a recovery, then the reason becomes `null`.

`tests/common/mod.rs` contains a small reference client that applies these rules.

## Configuration

Settings live in one TOML file, passed as the first argument. Set `price_source` on an exchange that repeats another one's prices. Changes to `liveness_window`, `unavailable_after`, a market's `enabled`, `conflation_interval`, and `deviation_alert_percent` apply within seconds without a restart. Other changes are logged as needing one.

| Environment variable | Purpose |
| --- | --- |
| `RUST_LOG` | Log filter, default `info` |
| `LOG_FORMAT=json` | Structured logs |
| `market_JWT_SECRET` | HS256 secret of at least 32 bytes, when JWT authentication is on |

Authentication is off in the shipped files, which the node only accepts on a loopback address. To turn it on:

```toml
[auth]
mode = "jwt"
secret_env = "market_JWT_SECRET"
```

Streams then need a token with `sub` and `exp`, as `Authorization: Bearer …` or in an HttpOnly `market_session` cookie. Snapshots stay anonymous.

## Testing

```bash
cargo test
```

62 tests, about 35 seconds. The freshness rule is checked against an independent model with 2,000 random event sequences. The acceptance tests run a real node against simulated exchanges over real sockets:

| Criterion | Checked by |
| --- | --- |
| AC-01 snapshot, AC-02 live update | `ac01_…`, `ac02_…` |
| AC-03 conversion, shared source, and missing rate | `ac03_…` |
| AC-04 silence, with the shipped thresholds | `ac04_…`: stale within 10 s, unavailable at about 30 s, others unaffected |
| AC-05 gaps, AC-05b planned disconnects | `ac05_…` (three kinds of gap), `ac05b_…` |
| AC-06 recovery, AC-08 operator timeline | `ac06_ac08_…` |
| AC-07 many customers | `ac07_…` for correctness, [load test](#results) for capacity |
| AC-09 quiet market | `ac09_…`, 9 s without trades at shortened thresholds |

Load test against a running node (address, clients, seconds, percentage of clients that stop reading):

```bash
cargo run --release --bin loadgen -- 127.0.0.1:8090 1000 30 1
```

## What the live feeds taught us

Checked on 2026-12-18 with a 25-minute recording of all three exchanges. These points answer or correct items marked "to verify" in the design:

1. **Tokocrypto's prices are Binance's prices.** All 76,013 trades recorded from Binance also appeared on Tokocrypto with the same id and price. For these pairs the three exchanges are two independent markets. Since 2026-12-18 the two therefore **count as one source** in the USDT/IDR rate (`price_source` in the configuration):
   - The rate is the mean of Indodax and Binance. Tokocrypto stands in while Binance is not current.
   - With Indodax down, the rate is marked `single_source`.
   - With two sources, the rate cannot tell which one is wrong when they disagree.

   Still true elsewhere: the Binance–Tokocrypto spread is always about zero, their outages are likely to coincide (R-4), and `price_deviation_percent` compares with a median that is always the Binance price, so it would blame Indodax for a Binance error.
2. **Tickers are sent on change, not every second.** Quiet pairs were silent for 35 to 60 s. Liveness must be judged per connection, where BTC/USDT guarantees traffic. A node must keep subscribing to BTC/USDT for this to work; `enabled = false` does.
3. **A 5 s window is too short for Indodax.** Its longest healthy silence was 6.0 s. The node uses 8 s, which still shows silence within the 10 s target.
4. **Indodax REST and stream ids are unrelated**, so "apply the highest version" is impossible. REST trades compare by time and never lower the version.
5. **Indodax recovery is exclusive** (`offset: N` returns what came after N), and history lasts only minutes, so quiet pairs need REST to start.
6. **Trade ids were contiguous** in every recorded stream, so they are used for gap detection.

## Results

Measured on 2026-12-18 on an Apple silicon laptop with 10 cores and 16 GB. Node, simulator, and load generator shared the machine, so treat these as indicative. They do not replace experiment E-2.

| Measure | Result | Target |
| --- | --- | --- |
| Live start to all nine markets current | about 2 s | 60 s |
| Receipt to event written, live feeds, 20 streams, 120 s | all 3,480 events ≤ 0.5 s | p95 ≤ 1.0 s |
| Trade to client, 10,000 streams, 1 % not reading, 150 s | p50 159 ms, p95 349 ms, p99 407 ms | p95 ≤ 1.0 s |
| Streams closed, sequence errors, version regressions in that run | 0, 0, 0 | 0 |
| Node memory with 10,000 streams | 221 MB | under 2 GB |
| Node CPU with 10,000 streams | 13 to 37 % of one core | |
| Egress per client, live feeds, all markets with conversion | 375 B/s | 500 B/s |
| Egress per client, simulator with every market changing | 1,837 B/s | |
| Live run, 18 minutes | 0 gaps, 0 resyncs, 0 status changes after start, 0 freshness violations, all 342 REST checks succeeded | |
| Exchange trade time to delivery, Binance and Tokocrypto, same run | over 99 % ≤ 0.5 s | p95 ≤ 2.0 s |
| Exchange trade time to delivery, **Indodax**, same run | **92 % ≤ 2 s, 98 % ≤ 3 s: misses the target** | p95 ≤ 2.0 s |

Indodax misses its proposed end-to-end target because of the exchange, not the node. It stamps trades in whole seconds, and in the recording they arrived 0.9 s (p50) to 1.64 s (p95) after that stamp. Conflation adds up to 0.5 s. The target needs a higher value for Indodax, or a shorter conflation interval.

With 5 % non-reading clients, the same test broke after about 80 s: macOS ran out of network buffers because the stalled *clients'* unread data was on the same machine. In a control run without slow clients no stream closed. Testing a higher slow share needs separate machines.

Running against live feeds and under load also exposed faults that short tests had missed, all fixed: a dead HTTP/2 connection that kept failing Indodax REST calls for minutes (the node now uses HTTP/1.1 for REST), and a readiness signal up to 500 ms early.

## Engineering decisions

[DESIGN.md](DESIGN.md#architecture-decisions-and-tradeoffs) explains the architecture. The build differs from it in these places:

| Design | Build | Why |
| --- | --- | --- |
| Latest-value slots plus a signal channel into the state task | One ordered, bounded queue, processed in batches | "Synced" must never overtake the trade it vouches for. Bursts still collapse into one update. |
| Identical bytes for every stream | Shared body, with a small head per stream | `seq` must rise by one per stream, also for filtered ones |
| Cooldown after repeated failures | Cooldown only after 429, 418, or 403, or when the exchange says not to reconnect | A 60 s cooldown after an ordinary outage would miss the 30 s recovery target |
| Second connection opens 12 h later | Opens at once, and its first lifetime is halved | Same offset between rollovers, with redundancy from the start |
| OpenTelemetry | Prometheus endpoint | The design's listed alternative; needs no collector in development |
| Egress IP in the operator API | Left out | Finding it requires calling an outside service |

## Not done yet

- **Decisions:** the price definition, targets, and data redistribution rights in [ANALYSIS.md](ANALYSIS.md#open-decisions). Redistribution blocks a public launch.
- **Verification:** the 48 h soak across real 24 h disconnects, the 20,000 stream stress test, several nodes, and a real load balancer in the path.
- **Authentication:** HS256 tokens are a stand-in until the Client identity service is known. There is no per-IP limit; the design gives that to the WAF.
- **Delivery and operations:** container image, infrastructure, CI/CD, dashboards, alerts, and runbooks.
- **Limits:** REST and connection budgets in the configuration are per node. Nodes sharing an egress IP must divide them.
