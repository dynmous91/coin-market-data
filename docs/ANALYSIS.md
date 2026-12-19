# Market Data: System Analysis

| | |
| --- | --- |
| Status | Draft for business review |
| Date | 2026-12-19 |
| Input | [REQUIREMENTS.md](../REQUIREMENTS.md) |
| Companion | [DESIGN.md](DESIGN.md) |
| Scope change | 2026-12-19: price history is now in scope, recorded from launch and kept permanently |

## Summary

The product is feasible: all three exchanges publish BTC/IDR, BTC/USDT and USDT/IDR through public live feeds, and one modest service can serve the agreed 1,000 viewers. Keeping price history permanently is also affordable, at an estimated 12 GB a year.

Checking the live feeds changed the problem in three ways that the business should know before building:

1. **Binance and Tokocrypto are one market for these pairs.** Every trade we compared was identical. The original scenario in the requirements, where the cheapest exchange moved from Binance to Tokocrypto, cannot happen with last-traded prices and has been corrected. There are two independent prices to compare, not three.
2. **A quiet market looks the same as a broken feed if you only check the price's age.** Binance BTC/IDR went 486 seconds without a trade while working normally. Feed health and trade age must be separate facts.
3. **Price gaps between exchanges are small, and the conversion rate can be larger than the gap.** Choosing one exchange's USDT/IDR rate over another's moved a converted BTC price by about Rp377,000, more than some of the gaps being compared. The product must show which prices are converted.

Two matters need an owner outside engineering before launch: **permission to store and redistribute each exchange's data**, and the **targets still marked proposed** below.

## Background

Client wants to give customers one live view of BTC and USDT prices on Indodax, Binance and Tokocrypto. Today the requirements describe customers checking exchanges one by one or waiting for a periodic refresh. No existing Client system, code or usage data was available to review, so this is analysed as a new system.

## Problem statement

Customers need to know three things at once: what BTC and USDT cost on each exchange now, whether those prices can fairly be compared, and whether each price can be trusted at this moment. They also need to look back: what was the price at a given moment, from launch onwards. Trust is the hard part. A wrong price shown confidently does more damage than a missing one.

## Business objectives

| Goal in requirements | What it means for the system |
| --- | --- |
| 1. Single view | Nine quotations: three pairs on three exchanges |
| 2. Current prices | Push changes to viewers instead of having them refresh |
| 3. Meaningful comparison | Same asset, same price definition, same currency, and independent markets |
| 4. Access during disruption | One exchange failing never affects another's quotations |
| 5. Trust | Every price carries its own status and last-trade time |
| 6. Sustainable cost | Live cost grows with viewers' bandwidth; storage grows slowly and predictably |
| 7. Traceable history | Find the recorded price at any second since launch, and know when a record is incomplete |

## Stakeholders and user personas

| Persona | Question they bring | What they need |
| --- | --- | --- |
| Customer | "What is BTC worth right now?" | Clear IDR prices, plain-language status |
| Trader | "Where is it cheaper, and is that gap real?" | Like-for-like comparison, conversion details, trade age |
| Anyone looking back | "What was the price at 14:05 last Tuesday?" | Price at a chosen time, history by period, visible gaps |
| Operator | "Which exchange is broken, since when, and is it back?" | Per-feed status, disruption history, alerts |
| Business owner | "Can we launch, and what will it cost?" | Open decisions, risks, cost drivers |

## Current system analysis

Evidence was gathered on 2026-12-19 from public, unauthenticated market data, read-only, from one location in short samples. It shows how the feeds behave; it is not a long-term reliability measurement.

### Finding 1: Binance and Tokocrypto share one order book

| Check | BTC/USDT | BTC/IDR | USDT/IDR |
| --- | ---: | ---: | ---: |
| Last 500 trades from each REST API: same ID, price, quantity and time | 500 / 500 | 500 / 500 | 500 / 500 |
| Live streams for 150 s: same trade ID and price | 13,573 / 13,573 | 1 / 1 | 35 / 35 |

Tokocrypto's API lists these pairs as symbol type `1`, which its documentation names "MAIN", and serves them from a Binance-compatible API.

Consequences:

- Any gap shown between them is a timing difference in delivery, not a price difference.
- They are still separate services with separate connections, so each keeps its own availability status.
- A fault in the shared market would probably affect both. Only Indodax is an independent alternative.

**Decision taken:** show all three exchanges, disclose the shared market, and never present the two as a price difference.

### Finding 2: trading frequency varies enormously

| Pair | Exchange | Sample | Longest gap between trades |
| --- | --- | --- | ---: |
| BTC/USDT | Binance / Tokocrypto | 13,573 trades in 150 s; peak 550 per second | 2.8 s |
| BTC/IDR | Binance / Tokocrypto | 500 trades in 2.5 hours | 486 s |
| USDT/IDR | Binance / Tokocrypto | 500 trades in 39 min | 40 s |
| BTC/IDR | Indodax | 500 trades in 45 min | 60 s |
| USDT/IDR | Indodax | 500 trades in about 2.4 hours | 133 s |
| BTC/USDT | Indodax | Last trade 30 min old; trades spread over 2.7 days | 2.9 hours |

A rule such as "stale after 10 seconds without a price" would mark healthy quotations as broken most of the time. Equally, Indodax BTC/USDT can be perfectly healthy and still too old to compare.

### Finding 3: the feeds support reliable failure detection

| Capability | Indodax | Binance | Tokocrypto |
| --- | --- | --- | --- |
| Public trade stream | Yes, with a public token printed in its documentation (expires September 2031) | Yes | Yes |
| Answers a connection check | Yes, about 40 ms | Yes, about 160 ms | Yes, about 170 ms |
| Sequence for detecting missed trades | Offset per message | Consecutive trade ID | Consecutive trade ID |
| Replay after reconnect | Yes; verified for recent trades | No; read latest by REST | No; read latest by REST |
| Trade time precision | Whole seconds | Milliseconds | Milliseconds |
| Forced disconnects | Possible through "internal rebalancing" | Every 24 hours | Every 24 hours |

Implementation traps found while testing, carried into the design:

- One Indodax message can hold several trades under one offset. Counting trades against offsets raises false gap alarms.
- If the requested Indodax replay is too old, it still returns 200 recent messages but omits `recovered: true`. Receiving data does not prove the gap was filled.
- Indodax's REST trade IDs differ from its stream sequence numbers, so the two cannot be matched by ID.

### Finding 4: real gaps are about the size of the conversion noise

Snapshot values taken within about a minute of each other, so illustrative only:

| BTC in IDR | Value |
| --- | ---: |
| Indodax BTC/IDR, traded directly | Rp871,212,000 |
| Binance BTC/USDT × Binance USDT/IDR (47,185.94 × 18,470) | Rp871,524,312 |
| Binance BTC/USDT × Indodax USDT/IDR (47,185.94 × 18,478) | Rp871,901,799 |

The first two differ by about Rp312,000 (0.04%). Changing only the rate source moves the result by about Rp377,000. This supports using each exchange's own USDT/IDR rate, showing the rate used, and avoiding any "profit opportunity" wording.

### Finding 5: complete history is affordable if stored by the second

| Choice | Rows a year | Estimated size a year | What is lost |
| --- | ---: | ---: | --- |
| Every trade | 4.1 billion | 410 GB | Nothing |
| **One record per second with trades** | **72 million** | **12 GB** | Order of trades within a second |
| One record per minute | under 5 million | under 1 GB | Movement within a minute |

Each one-second record keeps the first, highest, lowest and last price, plus volume and trade count. No price extreme is lost. **Recommendation:** store one-second records permanently.

The estimate uses measured activity: about 5.7 million Binance BTC/USDT trades a day over the last 30 days, with trades in 88% of sampled seconds. It assumes 100 bytes per trade and 170 bytes per one-second record, including indexes, and no compression.

### Finding 6: most recording gaps can be repaired, but not equally

| Exchange | Available from its public API | If Client misses some time |
| --- | --- | --- |
| Binance, Tokocrypto | One-second history, confirmed for a date 400 days back | Repair to the second |
| Indodax | Last 500 trades; one-minute history, confirmed for a date 400 days back | Repair to the second only if the last 500 trades cover the gap (about 45 min for BTC/IDR when measured), otherwise to the minute |

History must therefore record its own gaps and their quality. Otherwise "no trades happened" and "we were not recording" look the same.

## Functional requirements

All nine original requirements are kept. FR-10 and FR-11 were added to the requirements for history. The table records what analysis added.

| ID | Refinement |
| --- | --- |
| FR-01 Aggregation | All nine exchange and pair combinations are listed as tradable today. |
| FR-02 Unified view | "Last-update time" means the time of the last trade on the exchange. A separate field says when the feed was last confirmed healthy. |
| FR-03 Live updates | Viewers get the latest price, not every trade. At up to 550 trades per second no person can read each one. |
| FR-04 Normalization | BTC/USDT converts to IDR with the same exchange's USDT/IDR last trade. Original price, rate and rate time stay visible. |
| FR-05 Comparison | Only independent markets count towards "lowest", "highest" and "difference". |
| FR-06 Freshness | Status is based on feed health. Trade age is shown separately and decides whether a price may be compared. |
| FR-07 Availability | Tracked per exchange and per quotation. |
| FR-08 Recovery | Current again only after the connection, subscription and latest trade are all confirmed. |
| FR-09 Operations | Includes recent disruptions with start, end and cause category. |
| FR-10 Price recording | Permanently record all nine quotations from launch, at one-second detail. Detect, repair and label gaps. |
| FR-11 Price tracing | Look up the price at a moment, or over a period, by exchange and pair. Show original prices, IDR equivalents and gaps. |

### Business rules for status and comparison

| Situation | Status shown | Price shown? | Counts in comparison? |
| --- | --- | --- | --- |
| Feed healthy, last trade 60 s old or less | Current | Yes | Yes |
| Feed healthy, last trade over 60 s old | Current, with "no recent trades" | Yes, with its age | No |
| Feed interrupted for less than 30 s | Stale | Yes, marked | No |
| Feed interrupted for 30 s or more | Unavailable | Last known price, marked | No |
| No price ever received | Unavailable | No | No |
| USDT/IDR rate interrupted or over 5 min old | Original quotation unaffected | Converted value marked unusable | Converted value: no |

The 60-second and 5-minute limits are proposed. They sit just above the longest ordinary gaps measured on Indodax BTC/IDR (60 s) and USDT/IDR (133 s). During one day, Indodax USDT/IDR ranged only 0.27%, which bounds the error a slightly old rate would normally add.

### Business rules for history

- History starts when recording starts. Earlier prices are not included.
- The price at a moment is the last trade at or before it, shown with that trade's second.
- If that moment falls in an unrepaired gap, the answer says so and does not present an older price as certain.
- Store the exchange's original price. Calculate IDR equivalents from the same exchange's recorded USDT/IDR rate, so the original record is never altered.
- Never delete or average away one-second records. Minute, hour and day summaries are additions for speed.
- Repaired records carry their source, and minute-level repairs are never presented as second-level.

## Non-functional requirements

| Attribute | Target | Status |
| --- | --- | --- |
| Delivery latency, from Client receiving a price to the viewer seeing it | 95% within 1 s | Agreed working target |
| Disruption visible to viewers | Within 10 s | Agreed working target |
| Recovery after the source returns | Within 30 s | Agreed working target |
| Simultaneous viewers | 1,000 on one instance | Agreed working target |
| Service availability | 99.5% a month | Proposed |
| Accessibility | WCAG 2.2 AA; status never shown by colour alone | Proposed |
| Accuracy | Exact decimal arithmetic; no binary floating point for prices | Proposed |
| History completeness | 99.9% of each month's minutes recorded or repaired, per quotation | Proposed |
| History lookup speed | 95% of requests within 500 ms | Proposed |
| History protection | Lose at most 5 min of database changes; restore within 4 h | Proposed |
| Retention | Permanent | Agreed |
| Privacy | No accounts or personal data needed for the market view | Proposed |

The latency target starts when Client *receives* a price because the exchange's own delay is outside its control. That delay should still be reported. In the probe, Indodax trades arrived about 1 s after their timestamp, but its whole-second timestamps make this approximate.

## Operating environment and workload

| Item | Baseline | Basis |
| --- | --- | --- |
| Incoming trades | About 180/s average, 1,100/s peak, Binance and Tokocrypto together | Measured in one 150 s sample |
| Quotations | 9 | Requirements |
| Viewers | 1,000 | Agreed |
| Outgoing messages | Up to 2 per second per viewer, 2,000/s in total | Design limit |
| Stored history | About 196,000 one-second records a day; 12 GB a year | Estimate from measured activity |
| Outgoing data | About 0.9 MB/s; 2.3 TB if 1,000 viewers stay connected all month | Estimate at 450 bytes per message |

Market spikes will exceed this sample. Load tests should use at least five times the observed peak.

## Constraints and assumptions

- **Constraint:** trading, accounts, recommendations and order-book depth are out of scope. Price history is in scope; analytics built on it, such as indicators or forecasts, remain out.
- **Constraint:** history begins at launch, so recording should start as early as possible.
- **Constraint:** Indodax allows 180 public REST requests a minute. Binance allows a request weight of 6,000 a minute per IP address. An address shared with other users has less available.
- **Assumption:** public visitors may view the market without signing in. Nothing in the requirements mentions accounts.
- **Assumption:** customers may use price history, not only operators. To be confirmed.
- **Assumption:** customers read the product in Indonesian. The requirements do not say, so this needs confirming.
- **Unknown:** hosting location, budget, team skills and existing Client platforms.

## Existing solutions

| Option | Meets requirements? | Assessment |
| --- | --- | --- |
| Keep checking exchanges manually | No | The problem being solved |
| Customer's browser connects to each exchange | Partly | Cheapest to run, but conversion and status logic would run on devices Client cannot observe, and operators would see nothing (fails FR-09) |
| Server collects; customers poll | Mostly | Simple, but at 1 s polling it costs about 1,000 requests/s and an estimated three times the bandwidth |
| **Server collects; server pushes changes** | **Yes** | **Recommended.** One set of exchange connections whatever the audience size |
| Buy a commercial aggregator feed | Unknown | Could simplify licensing; coverage of Indodax and Tokocrypto, freshness and price were not evaluated |

## Feasibility analysis

| Area | Verdict |
| --- | --- |
| Technical | Feasible. Every needed feed was connected to and read successfully. |
| Operational | Feasible for a small team: one service and one database. The database adds backup and restore duties. |
| Economic | Bandwidth still dominates; history storage is small. Hosting quotes are still needed. |
| Legal | **Not established.** Rights to redistribute **and permanently store** data from all three sources need review. |

## Risk analysis

| Risk | Likelihood | Impact | Response | Owner |
| --- | --- | --- | --- | --- |
| Exchange terms restrict permanent storage or commercial redistribution | Unknown | Blocks launch | Legal review before public release | Business / legal |
| Customers read Binance and Tokocrypto as independent confirmation | High without a label | Misleading | Shared-market label; count once in comparisons | Product |
| A subscription dies silently while the connection looks healthy | Medium | Old price shown as current | Cross-check quiet quotations against REST | Engineering |
| Small price gap read as a trading opportunity | Medium | Customer loss, complaints | Show conversion and trade age; state that fees and execution are excluded | Product |
| Exchange changes or blocks its feed | Medium | One source lost | Isolated adapters, alerts, contract checks | Engineering |
| Exchange unreachable from the production network | Unknown | One or two sources lost | Test from the chosen hosting location first | Engineering |
| Tokocrypto stops sharing Binance's market | Low | Label becomes wrong | Compare trade IDs continuously and alert | Engineering |
| Client misses Indodax data for longer than its recent trades cover | Medium | One-second detail lost for that period | Alert early, repair by minute, label it | Engineering |
| History database lost | Low | Permanent record damaged | Off-site backups and tested restores | Engineering |
| Pair suspended by an exchange | Low | Missing quotation | Show unavailable; alert operators | Engineering |

## Success metrics and quality targets

| Metric in requirements | Proposed definition | Target |
| --- | --- | --- |
| Market data freshness | Share of displayed quotations whose feed was confirmed healthy in the last 10 s | 99% (proposed) |
| Customer update latency | Received by Client to shown in the browser, 95th percentile | 1 s (agreed) |
| Market data availability | Share of minutes each exchange's quotations are Current | 99% per exchange (proposed) |
| Disruption detection time | Loss of reliable data to visible status | 10 s (agreed) |
| Recovery time | Source reachable again to Current | 30 s (agreed) |
| Customer capacity | Viewers served within the latency target | 1,000 (agreed) |
| History completeness (new) | Minutes recorded or repaired ÷ minutes since recording began | 99.9% a month (proposed) |
| Cost per active customer | Monthly delivery cost ÷ average simultaneous viewers | Set after hosting quote |

Exchange availability depends partly on the exchange. Report market-caused and exchange-caused downtime separately.

## Acceptance criteria

AC-01 to AC-08 and AC-13 to AC-16 come from the requirements. AC-09 to AC-12 are proposed here. [DESIGN.md](DESIGN.md#testing-strategy) maps each to a check. The criteria added since the first draft are:

| ID | Scenario | Expected outcome |
| --- | --- | --- |
| AC-09 | Binance and Tokocrypto show the same price | Labelled as a shared market and counted once in the comparison |
| AC-10 | A pair has no trades for several minutes but its feed is healthy | Stays Current, shows its age, and leaves the comparison |
| AC-11 | The USDT/IDR rate is interrupted or too old | Converted values are marked unusable; original prices are untouched |
| AC-12 | The viewer's own connection drops | The page says so within 10 s and stops presenting prices as live |
| AC-13 | A user asks for a price at a past moment since launch | The last trade at or before that moment is returned, with its time, exchange, pair and currency |
| AC-14 | Recording was interrupted | The gap is repaired or shown as a gap, with its level of detail |
| AC-15 | The history database is unavailable | Live prices continue; recording catches up afterwards without loss or duplicates |
| AC-16 | The history database is lost | History is restored from backup within the agreed limits |

### Suggested corrections to the requirements

- **AC-05:** a missed intermediate trade does not make the latest price wrong. Only degrade the view while the latest price is in doubt.
- **Section 12:** the Coinbase reference is only an analogy; each exchange here has its own rules.

## Conclusion

Proceed with a server-side collector that pushes updates to customers and records one-second history permanently. Start recording early: second-level Indodax detail cannot be recovered later. Decisions still needed:

| Decision | Recommendation | Owner | Needed before |
| --- | --- | --- | --- |
| May Client store permanently and redistribute each exchange's data? | Get written confirmation | Business / legal | Storage: before permanent recording. Redistribution: before public launch |
| Who may view history? | Customers and operators | Product | History interface build |
| Comparison limits: 60 s trade age, 5 min rate age | Accept, then review after two weeks of data | Product | Build of comparison |
| Availability targets: 99.5% service, 99% per exchange | Accept as initial targets | Business | Launch |
| Language and sign-in | Indonesian, no sign-in | Product | Interface build |
| Hosting location and budget | Choose after testing exchange access from candidates | Engineering | Deployment |

Agreed on 2026-12-19: last traded price, IDR as the reference currency, same-exchange conversion rate, the shared-market label, the four working targets, and permanent price history from launch.

## Sources

- [Indodax market data WebSocket documentation](https://github.com/btcid/indodax-official-api-docs/blob/master/Marketdata-websocket.md)
- [Indodax public REST documentation](https://github.com/btcid/indodax-official-api-docs/blob/master/Public-RestAPI.md)
- [Binance WebSocket streams](https://github.com/binance/binance-spot-api-docs/blob/master/web-socket-streams.md)
- [Binance REST API](https://github.com/binance/binance-spot-api-docs/blob/master/rest-api.md)
- [Tokocrypto API documentation](https://www.tokocrypto.com/apidocs/)
