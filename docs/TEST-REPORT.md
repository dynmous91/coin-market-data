# Market Data: Test Report

## Honest price history — 2026-12-20

Full run with `npm test`: **124 of 124 scenarios pass** (56 unit, 39 integration, 29 browser). The load, overload and 72-hour tests were not run.

| Defect | Severity | Fixed and covered by |
| --- | --- | --- |
| D-3: converted history used the last USDT/IDR rate after recording of that rate had stopped | High | IT-38, which fails without the fix |
| D-4: gaps beyond 1,000 in one answer were left out without notice | High | IT-39, which fails without the fix |
| D-5: the page stopped reading a long history after four answers (QA-06, below), and could count a gap twice when it was cut between two answers | Medium | UT-54 to UT-56 |

## Logs, request numbers and a stuck exchange — 2026-12-19

Full run with `npm test`: **119 of 119 scenarios pass** (53 unit, 37 integration, 29 browser).

| Check | Result |
| --- | --- |
| Defect D-2, below | Fixed |
| Log that nobody reads (`RUST_LOG=trace`, output into a program that never reads) | Before: 3 of 3 requests for live prices got no answer within 3 s. Now: all answered within 2 ms |
| Request number from a real refused history request | Finds its cause in the log |
| Every measurement on `/metrics` is explained | Yes |
| 1,000 viewers, 2 minutes, 8,425 trades a second | All checks pass: 95% within 485 ms, 42 MB, 20% of one core. The 30-minute test and PT-02 were not repeated |

**D-2: an exchange could stay unavailable after it recovered (high, fixed).** The market and each feed measure silence separately. If messages resumed after the market had marked prices stale, but before the feed had given up its connection, nothing confirmed those prices again. They stayed stale, then unavailable, until the next disconnection, which Indodax may not cause for a long time. E2E-13 found it at random: it failed in 1 of 9 runs, and in 1 of 8 with the code from before this change. IT-37 now causes it every time; it fails without the fix. With the fix, E2E-13 passed 25 of 25 runs.

## API contract and start script — 2026-12-19

Full run with `npm test`: **114 of 114 scenarios pass** (51 unit, 34 integration, 29 browser). PT-01 and PT-02 were not repeated.

| Check | Result |
| --- | --- |
| API contract against real answers (IT-31) | Every documented answer of all 8 endpoints seen and valid, except `/readyz` 503, which lasts too briefly to ask for |
| Build from before the change against the new contract, real data | Valid; answers are unchanged |
| Contract made wrong on purpose, twice | IT-31 and IT-33 fail, as they should |
| History period starting in the future during an interruption (IT-34) | Used to report a gap ending before it began; fixed |

Two tests failed at random and were corrected. Neither was caused by the service:

- **E2E-20** failed in 6 of 25 runs, before and after this change alike. The prepared history could end one second before the service started, which is a real gap. It then passed 40 of 40 runs.
- **E2E-22** failed when the moment asked about fell on a whole minute, which the browser writes without seconds and Playwright rejects.

The sections below describe earlier runs.

## Independent QA verification — 2026-12-19

This section supersedes the release-readiness conclusion below, but does **not** replace or upgrade the previous run’s observations. The previous full run was produced by Claude, before the changes in this review. The project is on `developments` (HEAD `c4c47f7`, application files uncommitted); there is no immutable application revision.

**Decision: HOLD public release.** Continue local development and run the complete acceptance suite on a host permitted to open loopback sockets and use the local test database.

| Check | Current independent evidence | Status |
| --- | --- | --- |
| Rust unit tests (38) | 37 pass; UT-38 cannot bind its local public port | 37 verified, 1 blocked |
| Web unit tests (12) | 12 pass; web production build, QA TypeScript check and Rust Clippy (`--tests -- -D warnings`) pass | Verified |
| Integration (30) | All targets compile; IT-14 attempted but simulated exchange bind denied | 1 blocked, 29 not run |
| Browser E2E (29) | Harness compiles, E2E spec type-checks; no DB, socket permission denied | Not run (environment blocked) |
| PT-01 Capacity/load | Updated harness compiles; previous 30-minute result retained separately | Not rerun |
| PT-02 Overload stress | Debug and release harness compile; attempted via Allure runner; simulator bind denied | Blocked, zero measurements |
| AC-16 Restore | No production backup/restore implementation | Blocked by missing feature |

Fresh functional result: **49 verified, 2 blocked, 58 not run out of 109**. Do not report a fresh 108/109 pass. Allure’s prior functional report remains unchanged; the separate fresh stress report (`qa/report-stress/index.html`) shows one broken test, with the actual error attached.

### Subsequent local stress result and unified reporting

A later local run (after the restricted independent review) completed successfully. Source: `qa/results/stress/` raw Cargo output, recorded 2026-12-19 at approximately 13:26 WIB. PT-02 admitted 1,200 connections, rejected all 6,000 excess requests as expected, measured canary SSE p95 **397 ms** and readmitted freed slots in **16 ms**. These are local synthetic stress measurements, not browser-at-capacity or production benchmarks.

The main Allure report now includes a Performance & stress tests view with PT-01 (archived 30-minute capacity run plus 2-minute smoke attachment) and PT-02 (subsequent passing overload run), alongside 109 historical functional results. When the raw functional inputs were unavailable, the publisher recovered the existing generated report’s results, statuses, timestamps, steps and attachments, validated them against the prior summary, and archived the original. This is not a fresh functional run. The combined report contains 111 results: 110 passed and one historical E2E failure. Independent suite timestamps and raw evidence are retained; the combined view is not one simultaneous execution. `npm run report` refreshes and opens the main report, while `npm run report:generate` refreshes without a browser. Historical evidence above was not rerun by this reporting change.

### Targeted E2E-24 remediation and requirements reporting

- Market ages and historical range ends share a server-synchronized monotonic clock. The reconnect watchdog also uses elapsed monotonic time rather than mutable device wall time. UT-51 covers a wall-clock jump; E2E-24 now tests both initial skew and a later change, asserts the latest historical price, and verifies the actual history request end time.
- Fresh web build, QA TypeScript check and all 13 frontend unit tests passed. Targeted E2E-24 could not run in the review environment because the local database was unreachable.
- **Browser retest, 2026-12-19 13:42 WIB: E2E-24 passed** and replaced the earlier failure in the main report. An attempt at 13:41 had selected no tests because of a wrong name filter in `retest-clock.mjs`, now corrected. With the old device-clock behavior put back, E2E-24 fails with the original error. A separate run of all 29 browser scenarios also passed; it was not published to the main report.
- The requirement view is now **Business Requirements & Acceptance Criteria**. Unmapped AC-16 is visible as a skipped, not-executed coverage gap. No backup/restore implementation was added. Combined report: 113 entries, 112 passed and one planned coverage gap (before the browser retest, 111 passed and one historical E2E failure); 112 executable scenarios, not 113 executed tests.
- On a machine with the local test database and loopback access, use `cd qa && npm run retest:clock` to publish actual E2E-24 evidence without rerunning other suites. Reviewers can still run the full regression using `npm test`.

### Requirements and implementation traceability

The scenario parser confirms unique IDs for 50 unit, 30 integration and 29 E2E checks. Every FR-01–11 is mapped to functional scenarios. Of 12 official acceptance criteria, 11 have executable coverage (AC-16 missing). AC-09–12 are separately **proposed**, not approved requirements. Mapping a requirement does not prove all its conditions.

| Requirement | Representative scenario evidence | Independent interpretation |
| --- | --- | --- |
| FR-01 / FR-02: nine quotations with identity, currency and time | UT-16, UT-21, UT-36, UT-39–41; IT-01; E2E-01 | Local parsing/format checks pass; end-to-end coverage not refreshed |
| FR-03: live delivery | IT-02, IT-15; E2E-02; PT-01/02 | Previous SSE and browser evidence; current runtime not verified |
| FR-04: conversion correctness | UT-01, UT-02, UT-07; E2E-04/05/08/12/18 | Exact decimal and same-exchange rate rules pass unit tests |
| FR-05: independent comparisons | UT-03–05; E2E-03/06 | Shared-market and fallback rules pass unit tests |
| FR-06: freshness | UT-06, UT-09–11, UT-42, UT-49; E2E-07/24 | Unit rules pass; freshness policy awaits business acceptance |
| FR-07: availability and isolation | IT-03/07/09; E2E-10/13 | Appropriate scenarios; no fresh runtime evidence |
| FR-08: recovery and missed trades | UT-12–14, UT-17–20, UT-22; IT-04/05/06/10/25 | Local rules pass; runtime recovery not refreshed |
| FR-09: operations | UT-15; IT-03/14; E2E-10 | Unit disruption tracking passes; full operator dashboard/alerts missing |
| FR-10: permanent recording | UT-23–33, UT-37/38; IT-17/21–30; E2E-21/22 | Local rules pass except blocked UT-38; prolonged outage and restore unproven |
| FR-11: historical tracing | UT-43–47; IT-11/12/16/18/19/20; E2E-17–20/23/24 | Local chart tests pass; clock fix verified in a browser by E2E-24; long history still unproven |

### Findings and dispositions

| ID | Severity | Evidence and business impact | Disposition |
| --- | --- | --- | --- |
| QA-01 | High | D-1: `web/src/history.ts` used device wall time for history ending time, even though `MarketPage` corrects it from the server | Implemented shared time source (`main.ts`, `market.ts`, `history.ts`); expanded E2E-24 to assert the actual latest price, not merely chart visibility. Browser retest passed on 2026-12-19; closed |
| QA-02 | High | AC-16: backup restoration is required for permanent price history, but neither implementation nor acceptance test is present | Release blocker; PLAN-03 |
| QA-03 | High | AC-08 design asks for operator dashboard and alerts; private status JSON and Prometheus endpoint alone do not establish that workflow | Partial implementation; PLAN-06 |
| QA-04 | High | Previous capacity evidence reports 950 fast plus 50 slow clients, 966–1,000 connected at samples; latency is synthetic-source emission to SSE receipt, not 1,000 browser renders. Previous load gate counted repeated stalled disconnects as if each slow viewer was observed | Tightened gate to count unique stalled viewer identities; separate total event count. Harness compiles; rerun required. PT-02 adds overload/recovery at the production admission cap |
| QA-05 | High | DESIGN.md estimates 450 bytes/update and 0.9 MB/s at capacity; previous load artifact reports 4,809 bytes/update and estimated 9.6 MB/s (~10.7×). This affects delivery cost and hosting capacity | Measure real wire bytes (including proxy/TLS) with normal and peak traffic, then review cost target. No claim of actual hosting cost |
| QA-06 | Medium | `web/src/history.ts` caps pagination at four pages without detecting a remaining cursor; “all” history may silently truncate after ~4,000 daily points (~11 years) | Long-retention correctness scenario and explicit truncation/downsampling design needed before that limit; no unrelated UI redesign |
| QA-07 | High | REQUIREMENTS defines last trade at or before any past moment; design deliberately stores 1-second bars, not individual trade order/subsecond timestamps | Confirm second-level granularity with business; do not claim exact subsecond reconstruction |
| QA-08 | Medium | Allure is read-only; Playwright UI executes browser tests only. No single authenticated browser console launches all unit/integration/performance suites | Existing reporter preserved; full self-service execution requires agreed CI/runner integration. No custom dashboard built |

### Previous load baseline (not new measurements)

Read directly from `docs/load-test/report.json`, a 30-minute earlier Apple M4 run: 8,425 offered trades/s; p50 258 ms, p95 484 ms, p99 504 ms SSE delivery; peak service RSS 39 MB, mean CPU 18% of one core; zero mismatches across 16,506 recorded seconds; 9.6 MB/s estimated outgoing payload. Its 375 blocked-viewer disconnect events are **not** evidence of 25 unique stalled clients. The 2-minute earlier report below refers to different conditions. Neither run proves current performance after the review changes.

### Additional metrics to collect

| Metric | Gate / interpretation |
| --- | --- |
| Browser receipt-to-render and source-to-receipt separately | Agreed customer-visible p95 ≤1 s; report p50/p95/p99, samples and errors; synthetic SSE delivery a separate measure |
| Overload, admission and recovery | Healthy viewers stay connected, expected 503/429 vs unexpected errors separated; 30 s readmission proposed (PT-02) |
| History correctness and backlog | Zero mismatches/duplicates, gap coverage/repair level per pair, queue size and oldest pending age; 99.9% monthly completeness proposed |
| Resource and network saturation | Service and DB CPU/RSS, socket/file descriptors, DB pool wait, disk growth, ingress/egress bytes/s; capacity CPU/RSS targets from design are proposed |
| Long-term resilience | Availability, reconnect count, recovery time, memory growth slope, restart behavior; 72 h soak; distinguish exchange vs application outages |
| History latency and protection | p95 ≤500 ms, RPO ≤5 min, RTO ≤4 h all proposed; test query mix, backups and restore |
| QA process | Mapped/executed requirements, failure cause, flaky/retry rate, code coverage (not yet measured); do not equate mapping with code coverage |

### Reproduce on authorized local/staging host

Follow [README testing](../README.md#testing). Run normal functional suite first, then capacity and stress individually with no concurrent tests. Confirm the open requirements and obtain business acceptance before release. The [scenario plan](TEST-SCENARIOS.md#performance-scenarios-separate-opt-in-suites) labels proposed further experiments; no unmeasured metric is treated as passed.

---

## Previous Claude test report (historical evidence)

| | |
| --- | --- |
| Date | 2026-12-19 |
| Tested | The working copy of this project on that date (no version number or commit exists yet) |
| Environment | One development Mac, PostgreSQL 18, simulated exchanges, headless Chromium |
| Scenarios | [TEST-SCENARIOS.md](TEST-SCENARIOS.md) |
| Detailed results | `cd qa && npm run report`, see the [README](../README.md#testing) |

## Conclusion

**The previous run found one functional defect and incomplete release coverage. It is not ready for a public launch**, because backup and restore do not exist yet and some checks are still to be done.

| Level | Scenarios | Passed | Failed |
| --- | ---: | ---: | ---: |
| Unit | 50 | 50 | 0 |
| Integration | 30 | 30 | 0 |
| End to end, in a browser | 29 | 28 | 1 |
| **Total** | **109** | **108** | **1** |

## Defect

### D-1: Price history trusts the customer's clock (fixed)

Fixed and verified in a browser after this run; see [the retest](#targeted-e2e-24-remediation-and-requirements-reporting). The text below describes the defect as it was found.

- **Impact: high for affected customers.** The history chart can give an old price as the latest one. The live prices on the page are not affected.
- **Found by:** E2E-24.

| Customer's clock | What the history window shows |
| --- | --- |
| Right | Correct |
| 5 minutes slow | The chart ends 5 minutes early. It named Rp870,000,000 as the last price when the last recorded price was Rp875,000,000 |
| 2 hours slow, with recording started 50 minutes ago | No chart, and "recording has only just started" |
| 2 hours fast | No chart, and "no trades recorded in this period" |

- **Cause:** the live page corrects for a wrong clock using the server's time. The history window does not; it uses the device's own time (`web/src/history.ts`, in `load`).
- **Suggested fix:** give the history window the corrected time that the live page already has. E2E-24 then confirms it.

## Results by acceptance criterion

| Criterion | Result | Evidence |
| --- | --- | --- |
| AC-01 Open the view | Pass | IT-01, E2E-01 |
| AC-02 Live change | Pass | IT-02, E2E-02, E2E-03 |
| AC-03 Currencies | Pass | UT-01, UT-02, E2E-04, E2E-05 |
| AC-04 Exchange stops | Pass | UT-09, UT-11, IT-03, IT-09, E2E-10, E2E-13 |
| AC-05 Missed updates | Pass | UT-19, UT-20, UT-22, IT-04, IT-05, IT-24, IT-25, E2E-11 |
| AC-06 Recovery | Pass | UT-09, IT-03, E2E-10, E2E-13 |
| AC-07 Many viewers | Pass | Load test below, IT-02, IT-08, IT-13, E2E-09 |
| AC-08 Operator view | Pass on the status page; there is no dashboard or alert yet | UT-15, IT-03, E2E-10 |
| AC-09 Shared market (proposed) | Pass | UT-03, UT-04, E2E-06 |
| AC-10 Quiet market (proposed) | Pass | UT-06, UT-10, E2E-07 |
| AC-11 Rate lost (proposed) | Pass | UT-07, E2E-08, E2E-12 |
| AC-12 Viewer offline (proposed) | Pass | UT-48, UT-49, E2E-14 to E2E-16 |
| AC-13 Past price | Pass | IT-16, IT-18, E2E-17 to E2E-19 |
| AC-14 Gaps | Pass | IT-22, IT-23, E2E-20, E2E-21 |
| AC-15 Database down | Pass for interruptions of seconds | IT-26, E2E-22 |
| **AC-16 Restore from backup** | **Not tested: backup is not built** | None |

D-1 affects FR-11 (price tracing). The lookup of a price at a chosen moment is still right.

## Measurements

| Measure | Result | Target |
| --- | ---: | ---: |
| Change visible in the browser, 95% of 40 changes during constant trading | 464 ms | 1,000 ms |
| Change delivered to 1,000 viewers at 8,425 trades a second, 95% | 486 ms | 1,000 ms |
| Silent exchange visible to customers | 6.9 s | 10 s |
| Recovery after an exchange returns, slowest of the runs | 5.9 s | 30 s |
| Frozen customer connection admitted | 8.0 s | 10 s |
| Recorded seconds that differ from the trades sent, in the load test | 0 of 1,386 | 0 |

The load test was a 2-minute run. The [30-minute run](load-test/report.html) earlier the same day, before the last review of the backend, passed the same checks. Recovery varies with the waiting time before reconnecting: 0.3 s to 5.9 s in these runs.

The service that was running against the real exchanges was also looked at, without changing it. All nine quotations were current, the latest BTC/IDR trade matched Binance and Tokocrypto exactly, and about 70,000 trades seen on both exchanges carried the same price.

## Can these tests be trusted?

Five faults were planted in a separate copy. Every one was caught.

| Planted fault | Caught by |
| --- | --- |
| Binance and Tokocrypto counted as two markets | UT-03, UT-04 |
| Missing trades not noticed | IT-25 |
| A lost customer connection noticed after 25 s | E2E-14 |
| Past moments read in the device's time zone | E2E-17 |
| The chart line drawn across a gap | E2E-20 |

## Not tested yet

| What | Why it matters | Needed before |
| --- | --- | --- |
| Backup and restore (AC-16) | Price history is permanent and cannot be fully rebuilt | Public launch |
| 72 hours against the real exchanges | Covers the real 24-hour disconnections and slow leaks | Public launch |
| The hosting location, HTTPS proxy and container | None exist yet | Public launch |
| Dashboards and alerts | An operator must currently look at the status page | Public launch |
| A database outage of 30 minutes, and recording stopped for 2 hours | The design asks for these lengths; the tests use seconds | Public launch |
| History lookup speed with five years of data | The 500 ms target is unproven | History grows large |
| Screen readers, Safari, Firefox and real phones | Only Chromium was used, with automatic accessibility checks | Public launch |

A small observation, not counted as a defect: prices drop trailing zeros, so 47,200.30 USDT is shown as `47.200,3 USDT`. The value is right, but the number of decimals changes as prices move.

## Business acceptance checklist

Automated tests cannot decide these. Someone from the business should confirm them on the running page:

- [ ] The Indonesian wording is clear and suits customers.
- [ ] The shared-market note is understood by someone who has not read the analysis.
- [ ] A price older than 60 s, or a rate older than 5 minutes, may be left out of comparisons.
- [ ] Customers, not only operators, may see price history.
- [ ] Each exchange permits its prices to be stored permanently and shown publicly.
