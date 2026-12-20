# Market Data

Live BTC and USDT prices from Indodax, Binance and Tokocrypto, compared in rupiah and recorded permanently.

## Key features

- Nine live quotations (BTC/IDR, BTC/USDT and USDT/IDR on each exchange), pushed to the browser as they change.
- Honest status: a lost feed is shown as stale or unavailable, and is never confused with a quiet market.
- Lowest, highest and difference in rupiah, with Binance and Tokocrypto counted once because they share a market.
- Permanent one-second price history, with charts and "what was the price at this moment?".
- Interrupted recording is refilled from the exchanges, or shown as a gap.

## Table of contents

- [Problem](#problem) · [Solution](#solution) · [Demo](#demo) · [Product features](#product-features) · [Business use cases](#business-use-cases)
- [System architecture](#system-architecture) · [Tech stack](#tech-stack) · [How it works](#how-it-works) · [API endpoints](#api-endpoints)
- [Engineering decisions](#engineering-decisions) · [Results](#results) · [Project structure](#project-structure) · [Getting started](#getting-started)

## Problem

Client customers compare prices across exchanges that quote in different currencies and fail in different ways. An old price that looks live, or a comparison of two copies of the same market, leads to wrong decisions. Full background: [requirements](REQUIREMENTS.md), [analysis](docs/ANALYSIS.md), [design](docs/DESIGN.md).

## Solution

One Rust service keeps a connection to each exchange, holds the latest state in memory and streams changes to browsers. It also writes every second's prices to PostgreSQL. Live prices never wait for the database.

## Demo

Run `sh scripts/dev.sh` and open <http://127.0.0.1:8080>. The page uses real exchange data. Its text is in Indonesian and its times are in WIB.

## Product features

| Feature | Behaviour |
| --- | --- |
| Market view | Original price, rupiah value, conversion rate and its time, status, age of the last trade |
| Comparison | Uses only current prices with a trade in the last 60 s; says why when it is unavailable |
| Connection loss | A banner appears, prices are marked as not live, and the comparison is hidden |
| History | Periods from one hour to everything, in the original currency or rupiah, with gaps marked |
| Past price | The last trade at or before a chosen second, with a warning when the answer is uncertain |
| Operations | Private status page, health checks and Prometheus metrics |

## Business use cases

- A customer checks where BTC is cheapest in rupiah right now.
- Support checks the price at the second a customer asks about.
- An operator sees which exchange failed, since when, and whether it recovered.

## System architecture

```mermaid
flowchart LR
  E[Indodax, Binance,<br/>Tokocrypto] -->|WebSocket, REST| A[Feed adapters]
  A --> S[Market store<br/>and health rules]
  S --> P[Publisher<br/>500 ms window]
  P -->|event stream| B[Browser]
  A -->|every trade| R[Recorder]
  R --> Q[(Disk queue)] --> DB[(PostgreSQL)]
  X[Gap repairer] --> DB
  E -->|exchange history| X
  DB --> H[History API] --> B
  S --> O[Status and metrics<br/>private port]
```

## Tech stack

| Part | Choice |
| --- | --- |
| Service | Rust, Tokio, Axum, SQLx |
| History | PostgreSQL 18, monthly partitions |
| Web page | TypeScript and Vite, no runtime dependencies |
| Live delivery | Server-Sent Events |

## How it works

1. An adapter subscribes to an exchange, then confirms the latest trade by REST. Only then is a quotation *current*.
2. A connection that stays silent for 7 s is replaced. When one pair is quiet, the service checks by REST that its subscription still works.
3. USDT prices are converted with the same exchange's USDT/IDR price. The original is always shown.
4. Changes are sent at most every 500 ms.
5. Each trade also updates a one-second record, which goes through a disk queue to the database and into minute, hour and day summaries.
6. Missing periods are refilled from exchange history. Binance and Tokocrypto can be restored to the second. Indodax can be restored to the second for recent trades and otherwise to the minute.

## API endpoints

Public, port 8080:

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/markets` | Current snapshot |
| `GET /v1/stream` | Events: `snapshot`, `update`, `heartbeat` |
| `GET /v1/history?exchange=&pair=&from=&to=&interval=&currency=` | Prices in a period. `interval` is `1s`, `1m`, `1h` or `1d`; `currency` is `original` or `idr` |
| `GET /v1/history/at?exchange=&pair=&at=` | Price at a moment |

Private, port 9090, and never to be exposed publicly: `/livez`, `/readyz`, `/metrics`, `/ops/status`.

Every public answer carries an `X-Request-Id`. To find out what happened to a request, an exchange or a recording gap, see [operations](docs/OPERATIONS.md).

**API reference:** with the service running, open <http://127.0.0.1:9090/docs>. It explains every request, answer, error and stream event, with examples and the requirements behind them. The same contract is in [docs/openapi.json](docs/openapi.json) (OpenAPI 3.1), for tools and client generators.

The contract is generated from the code, and tests compare it with real answers. After changing an endpoint, update the file and review the difference:

```bash
cd service && cargo run -- openapi > ../docs/openapi.json
```

Examples:

```bash
curl "http://127.0.0.1:8080/v1/markets"
```

```bash
curl -N "http://127.0.0.1:8080/v1/stream"
```

## Engineering decisions

These add to or differ from the [design](docs/DESIGN.md):

| Decision | Reason |
| --- | --- |
| A viewer that falls behind receives a fresh `snapshot`; one that cannot receive at all is disconnected after 10 s | No viewer holds memory or sees a mix of old and new prices |
| Plain SVG chart instead of a chart library | Gaps must break the line, and the page needs nothing else from a library |
| Extra response fields `statusSince` and gap `detail` | The page and operators need them; existing fields are unchanged |
| The database stores how far each quotation is fully recorded | A crash leaves an exact gap to refill |
| Past prices resolve to whole seconds | That is the recorded detail |
| Updates carry whole quotations | Clients replace, never merge; messages are larger than the design estimated (see [Results](#results)) |

Added after a review of the backend:

| Decision | Reason |
| --- | --- |
| A PostgreSQL lock lets only one running copy record. Others show live prices and stand by | Copies may overlap during a release or run permanently. A waiting copy queues prices for 30 s, so a normal handover leaves no gap; after a longer wait the gap is refilled |
| Live recording is written through the connection that holds the lock | A copy that loses the lock can no longer report progress or gaps |
| Each history answer reads prices and gaps from one database snapshot | A repair finishing mid-answer cannot make an incomplete answer look certain |
| Trades dated more than 7 days ago are rejected | One wrong date from an exchange used to block all recording |
| The service exits with an error if the recorder or writer crashes, so that its supervisor restarts it | Recording could otherwise stop while live prices looked healthy |
| Database faults during gap repair are logged as errors and counted in `gap_repair_errors_total` | They were hidden among ordinary outages |
| The server asks the operating system to buffer at most 16 KB per viewer (Linux can hold about 50 KB in a burst), and the page treats prices more than 8 s late as not live | Slow viewers used to see old prices as live |

Added with the API contract:

| Decision | Reason |
| --- | --- |
| The contract is generated from the handlers and their types, and each endpoint is registered together with its description | A separately written contract drifts; an endpoint can no longer be added undescribed |
| The reference is on the private port and cannot send requests | It describes operator endpoints. Publishing it to customers is a separate decision |
| Reasons, methods and detail levels are fixed lists in the code instead of free text | The contract lists exactly what can occur. Answers are unchanged |
| A history period that starts in the future has no gap | While recording was interrupted, such a request used to report a gap that ended before it began |

Added with the logs and request numbers:

| Decision | Reason |
| --- | --- |
| Every log line names its event, and can be written as JSON | Causes can be searched for, and alerts do not depend on wording |
| Each public answer has an `X-Request-Id`, always chosen by the service | A customer's report leads to its cause. A number from a client could mislead |
| A gap keeps one number from opening to repair | Before, only failures were logged, so a success looked the same as silence |
| Requests are counted and timed, but logged one by one only on demand | At full load this would be thousands of lines a second |
| Problems that repeat quickly are logged once, then counted | An exchange that changes its format could fill the log |
| A feed confirms its prices again whenever the market has marked them stale | After a pause of about 7 s an exchange could stay unavailable although it had recovered |
| Logging never waits for its reader | A paused terminal used to stop the whole service, live prices included |

Added after comparing the history with the design again:

| Decision | Reason |
| --- | --- |
| Converted history has no value while recording of its USDT/IDR rate is interrupted | The chart used to convert with the last rate, although a single lookup called the same rate uncertain |
| More than 1,000 gaps in one answer are joined into the last one | They used to be left out, so prices seemed complete where they were not |
| The page reads a history to its end and joins gaps that were cut between two answers | It used to stop after four answers, about 11 years of days, and could count one gap twice |

`/ops/status` shows each copy's recording role: `recording`, `standby`, or `waiting` when undecided.

## Results

Measured on 2026-12-19 on one development Mac. "Simulated" means local stand-ins for the exchanges that can be made to fail on command.

| Check | Result | Target |
| --- | --- | --- |
| Update delivery, 20 viewers, simulated | 95% within 0.50 s | 95% within 1 s |
| Silent exchange detected, simulated | 6.5 s | 10 s |
| One pair silently dropped, simulated | 4.6 s (Indodax), 6.4 s (Tokocrypto) | 10 s |
| Recovery after the exchange returns, simulated | 0.5 s | 30 s |
| Service stopped for 10½ minutes, real exchanges | All nine pairs refilled to the second | Refilled or shown as a gap |
| Stored minutes against the exchanges' own candles, 15 minutes including that stop | 0 differences in open, high, low, close and volume | No target set |
| Database outage, simulated | Nothing lost or duplicated | Same |
| 1,000 viewers for 30 minutes, simulated (AC-07) | 95% within 0.48 s, 0 healthy viewers lost | 95% within 1 s, none lost |
| Memory and processor in that test | 39 MB at most, 18% of one core on average | 256 MB and 50% (proposed) |
| Recording in that test | 0 of 16,506 seconds differ, 0 gaps | 0 |
| Replacing the recording copy with a waiting one, simulated | No gap | No gap |
| Memory with one viewer, real exchanges | 20 MB | No target set |

The 1,000-viewer test sent 8,425 trades a second, five times the busiest second in our recorded history. 25 viewers read slowly and 25 stopped reading; the stalled ones were disconnected as intended. Viewers and service ran on the same Mac, so internet delay is not included. See the [full report](docs/load-test/report.html). That run used the version before the backend review; a 2½-minute run after it passed the same checks with the same delivery time.

Automated tests: 124 scenarios (56 unit, 39 integration, 29 browser), all passing on 2026-12-20. Before that day's history fixes, a 2-minute capacity test passed too; the 30-minute and overload tests were not repeated. See the [test report](docs/TEST-REPORT.md). The page was checked in a browser at desktop and phone widths, in light and dark, with the keyboard for the history window, and through a real disconnection.

**Outgoing data is higher than designed.** Updates average 1.2 KB, not 450 bytes. At the observed 1.8 updates a second, 1,000 permanently connected viewers would use about 5.5 TB a month instead of 2.3 TB, before compression. Budget for this, or compress the stream at the proxy.

### Not done yet

- A 72-hour run.
- Backup and restore (AC-16).
- A server to deploy to, and the HTTPS proxy in front of the service.
- Somewhere to send alerts. They are shown in Grafana, but nobody is notified.
- The delivery pipeline has not run on GitHub yet; its steps were run locally.
- Screen reader testing. Automatic accessibility checks and keyboard use are covered.
- Legal confirmation that exchange data may be stored and shown publicly. Get this before a public launch.

## Project structure

```text
service/
  config/default.toml   exchanges, limits and timings
  migrations/           database schema and permissions
  src/feeds/            exchange connections
  src/market/           latest prices, status, conversion, comparison
  src/live/             public API and event stream
  src/history/          recording, queue, repair, lookups
  src/ops.rs            health, status, metrics
  src/contract/         API contract and reference page
  src/telemetry.rs      log format and limits
  tests/                whole-service tests with simulated exchanges, and the load test
web/src/                market and history page
qa/                     browser tests, and the command that runs and reports every level
docs/                   analysis, design, operations, API contract, test scenarios and test report
db/, compose.yaml       local PostgreSQL, container and monitoring
Dockerfile              production image: the service and the page
monitoring/             Prometheus settings, alerts with tests, Grafana dashboard
.github/workflows/      checks on every change, and publishing of releases
scripts/dev.sh          starts everything locally
scripts/stop.sh         stops a running copy
scripts/deploy.sh       runs the production image, with rollback
scripts/monitoring.sh   starts Prometheus and Grafana
```

## Getting started

### Prerequisites

Rust 1.89 or newer, Node.js 22.12 or newer, and Docker.

### Installation

Build the page:

```bash
cd web && npm ci && npm run build
```

### Environment variables

`scripts/dev.sh` copies [.env.example](.env.example) to `.env` on first use.

| Variable | Purpose | If unset |
| --- | --- | --- |
| `RECORDER_DATABASE_URL` | Recording | Prices are not recorded |
| `HISTORY_DATABASE_URL` | History lookups, read-only | History returns 503 |
| `MIGRATION_DATABASE_URL` | Schema changes by the `migrate` command | `migrate` fails |
| `DATABASE_URL` | Tests only | History tests fail |
| `LOG_FORMAT` | `text` or `json` | `text` |
| `RUST_LOG` | How much is logged; see [operations](docs/OPERATIONS.md#reading-the-log) | `info` |

### Running

Start the database and the service from the project folder:

```bash
sh scripts/dev.sh
```

If a copy is already running, it is stopped first, so the ports are free. A different program on those ports is named and left alone.

Stop the service with Ctrl+C, or with `sh scripts/stop.sh` if it runs elsewhere. The database keeps running; `docker compose stop` stops it and keeps the history.

### Monitoring

Start Prometheus and Grafana beside a running service, then open <http://127.0.0.1:3001>. No sign-in is needed to look:

```bash
sh scripts/monitoring.sh
```

`sh scripts/monitoring.sh stop` stops them and keeps the measurements for 30 days or 1 GB. [Operations](docs/OPERATIONS.md#dashboard) explains the dashboard and what to do about each alert.

### Deploying

Build the production image and run it here in place of `scripts/dev.sh`:

```bash
sh scripts/deploy.sh
```

It returns to the previous version if the new one does not become ready. [Operations](docs/OPERATIONS.md#releasing) covers rollback and releases.

### Testing

[Test scenarios](docs/TEST-SCENARIOS.md) lists what is tested and which requirement it covers. The [test report](docs/TEST-REPORT.md) gives the latest results.

Tests use simulated exchanges and temporary databases, so they never touch recorded prices and can run while the service is running. Start the database first:

```bash
docker compose up -d --wait
```

The test tools need Node.js 22.18 or newer. With nvm, run `nvm use` in `qa` first, in the same terminal.

Install the test tools, once:

```bash
cd web && npm ci && cd ../qa && npm ci && npx playwright install chromium-headless-shell
```

Run the unit, integration and browser tests, about 6 minutes. This fails if anything fails or any listed scenario did not run:

```bash
cd qa && npm test
```

Read the unified report of the latest completed functional and stress runs in a browser:

```bash
cd qa && npm run report
```

The report is set up like the [Allure 3 demo](https://github.com/allure-framework/allure3-demo): the latest independently executed suites, shown as several views. Check each scenario’s execution date; these are not necessarily the same run.

| View | Use it to |
| --- | --- |
| All tests | Search everything |
| Business Requirements & Acceptance Criteria | See which tests prove a requirement, at every level |
| End-to-end, Integration, Unit | Look at one level. Browser tests include named steps, a screenshot and a trace that replays the page |
| Performance & stress tests | PT-01 capacity/load + PT-02 overload stress, measured metrics, checks and raw evidence |
| Dashboard | See the latest results, balance of levels and trends over report publications |
| `qa/report/csv/results.csv` | Open the results in a spreadsheet |

To replay a trace, open the trace in a browser test. The report uses the viewer at trace.playwright.dev, so allow the pop-up. To stay offline, run `npx playwright show-trace` in `qa` with a `trace.zip` from `qa/results/playwright`.

Unit and integration tests show a duration of 0 s, because their times are not measured one by one.

Choose, run and watch browser tests at <http://127.0.0.1:18183>. Stop it with Ctrl+C:

```bash
cd qa && npm run ui
```

To run one level only, use `npm test` in `web`, or `cargo test` in `service` with `DATABASE_URL` from [.env.example](.env.example).

The 1,000-viewer capacity test takes 30 minutes; set `LOAD_MINUTES` for a shorter smoke run (not acceptance evidence). It writes a live report to `service/target/load-test/report.html`. The main Allure report imports the completed capacity artifact as PT-01 (a 30-minute result takes priority over shorter smoke evidence). Refresh with `cd qa && npm run report` after completion:

```bash
cd service && DATABASE_URL=postgres://market_admin:local-admin@127.0.0.1:55432/market cargo test --release --test load
```


#### Independent review and overload (PT-02)

The [independent QA verification](docs/TEST-REPORT.md#independent-qa-verification--2026-12-19) records fresh results separately from Claude's earlier full run. Release remains on hold: 49 fresh functional passes; several socket/DB/browser-dependent checks could not run in the restricted review environment. The history-clock fix has since passed its browser retest (E2E-24); the tightened capacity check still needs runtime retesting.

For a bounded local-only stress experiment at the configured 1,200-stream ceiling, use a host that allows loopback sockets and sufficient open file descriptors. No actual exchange connections and no history database are used by PT-02. Do not run concurrently with the capacity test or against production.

```bash
ulimit -n 4096
cd qa && npm run stress
```

The stress test ramps to 1,000 and then 1,200 admitted SSE streams, submits 20 waves of 300 excess attempts, distinguishes expected 503 responses, checks a price-update canary, and measures slot release/readmission. It is **not** a browser-at-capacity, database stress or soak test. Its Allure report contains business intent, workload, assertions, raw output, run ID and working-tree context; it retains its independent raw evidence and is also included in the main Allure report. Open the main dashboard on loopback:

```bash
cd qa && npm run report
```

Main report: `qa/report/index.html`, Performance & stress tests tab. The standalone view remains available with `npm run stress:report`. Both `npm test` and `npm run stress` update the main report when completed functional evidence is available; `npm run report:generate` refreshes it without opening a browser. A test running in the background does not replace the last completed evidence. If upgrading from a legacy report with no completed raw functional results, the report publisher recovers matching previously published functional evidence, labels it historical, and archives the original report under `qa/results/legacy-functional-report`. It never claims that the recovered tests were rerun. The independent review was blocked by socket permission, but the subsequent local stress run passed (1,200 admitted, 6,000 rejected, canary SSE p95 397 ms, readmission 16 ms). See the scenario plan for mixed history load, long interruptions, backup/restore, soak and compatibility checks. Allure is a reports interface; `npm run ui` provides browser execution for E2E only, not all test levels. An authorized CI/test execution console is a separate outstanding capability.


#### Targeted clock regression retest

The Business Requirements & Acceptance Criteria view links E2E-24 to FR-06 (freshness) and FR-11 (history). The shared server clock uses monotonic elapsed time, and the regression covers a device starting two hours slow then jumping forward. UT-51 verifies the clock in isolation. To rebuild and retest only the affected frontend unit suite and E2E-24, then publish actual outcomes without discarding other suites:

```bash
docker compose up -d --wait
cd qa && npm run retest:clock
npm run report
```

If the database cannot be reached, the unit result is still published but E2E-24 retains its previous result. No environment blocker or proposed requirement is counted as a passing test. AC-16 is explicitly reported as a skipped coverage gap because backup/restore is not implemented.
