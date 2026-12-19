# Client — Real-Time Multi-Exchange Market Data

| Project context | Details |
| --- | --- |
| Business domain | Cryptocurrency market data aggregation |
| Company | Anonymous Client |
| Market data sources | Indodax, Binance, and Tokocrypto |
| Assets | Bitcoin (BTC) and Tether (USDT) |
| Document status | Draft business requirements |

## 1. Business background

Client provides customers with a centralized view of cryptocurrency prices across multiple exchanges. Trading activity and liquidity cause prices to change throughout the day. Indodax runs its own market, while Binance and Tokocrypto share one market for the trading pairs in scope. Customers need timely, comparable market information to understand the value of BTC and USDT across these markets.

When customers must check several exchanges independently or wait for a periodic refresh, their market view can become outdated between requests. This affects their ability to evaluate price differences and their confidence in the information Client provides.

## 2. Business problem

Client needs to keep its customers' market view up to date as prices change across Indodax, Binance, and Tokocrypto, while making the freshness and availability of each exchange's information visible.

| Business problem | Business impact |
| --- | --- |
| Prices change between customer requests | Customers may act on stale information. |
| Market information is spread across exchanges | Customers spend additional time comparing prices. |
| Exchanges can quote assets in different currencies | Customers may incorrectly compare prices in different units. |
| An exchange connection can be interrupted | Customers may lose visibility or mistake old prices for current prices. |
| Repeated customer requests for changing data | Higher customer demand may increase operational cost. |
| Past prices are not recorded by Client | Customers and operators cannot trace what a market price was at an earlier time. |

## 3. Business scenario

A Client customer opens a market view to compare the price of Bitcoin across three exchanges. While the customer is viewing the prices, trading activity changes the market.

| Exchange | At 10:00:00 | At 10:00:05 |
| --- | ---: | ---: |
| Indodax | Rp1,500,000,000 | Rp1,502,000,000 |
| Binance | Rp1,498,000,000 | Rp1,503,000,000 |
| Tokocrypto (shared market with Binance) | Rp1,498,000,000 | Rp1,503,000,000 |

These figures are hypothetical and expressed in IDR for comparison. Within five seconds, the lowest displayed price moves from the market shared by Binance and Tokocrypto to Indodax. Binance and Tokocrypto show the same price because they share one market, so they count as one price in the comparison. Client must reflect the change within the agreed update latency target. If an exchange stops reporting market information, the customer must be able to recognize that its displayed price may be outdated.

The same business need applies to customers monitoring the value of USDT across exchanges and comparing its quotation against IDR where market data or a suitable conversion rate is available.

## 4. Business goals

1. Give customers a single market view of BTC and USDT prices from the three exchanges.
2. Keep customer-visible prices current within an agreed freshness target.
3. Enable meaningful cross-exchange price comparisons through consistent asset and quotation currency information.
4. Maintain customer access to available market data during individual exchange disruptions.
5. Preserve customer trust through transparent data freshness, availability, and recovery status.
6. Support growth in simultaneous market-data consumers with sustainable operating costs.
7. Keep a permanent, traceable record of market prices from the start of recording onwards.

## 5. Stakeholders and user stories

| Stakeholder | User story |
| --- | --- |
| Customer | As a customer, I want to see BTC and USDT prices from multiple exchanges in one place so that I can understand current market conditions. |
| Trader | As a trader, I want to compare equivalent market prices across exchanges so that I can evaluate price differences. |
| Customer | As a customer, I want prices to update while I am viewing the market so that I can follow price movements. |
| Customer | As a customer, I want to know when a price was last updated and whether its source is available so that I can assess its reliability. |
| Client operator | As an operator, I want to identify unavailable or delayed exchange data so that I can investigate disruptions and verify recovery. |
| Customer or operator | As a customer or operator, I want to look up the price at a past moment or over a period so that I can trace how the market moved. |

## 6. Functional requirements

| ID | Feature | Business requirement |
| --- | --- | --- |
| FR-01 | Market data aggregation | Collect and expose current BTC and USDT market prices from Indodax, Binance, and Tokocrypto for supported trading pairs. |
| FR-02 | Unified market view | Identify the exchange, base asset, quote currency, price, and last-update time of each market quotation. |
| FR-03 | Live price updates | Deliver changes to customers following a market view within the agreed update latency target. |
| FR-04 | Currency normalization | Support comparison in a common quotation currency when a valid conversion rate is available. Identify the original quotation and converted value. |
| FR-05 | Cross-exchange comparison | Allow customers to compare equivalent prices for the same asset across available exchanges. |
| FR-06 | Data freshness | Distinguish current, stale, and unavailable market quotations using the agreed freshness policy. |
| FR-07 | Exchange availability | Expose the availability status of each exchange and continue presenting valid market prices from other sources when one exchange is disrupted. |
| FR-08 | Market data recovery | Detect interrupted or incomplete market updates when possible and resume publishing reliable market information after recovery. |
| FR-09 | Operational visibility | Provide operators with visibility into data freshness, exchange connectivity, disruptions, and recovery. |
| FR-10 | Price recording | Permanently record market prices for every supported exchange and trading pair from the start of recording. Detect, repair where possible, and identify periods that were not fully recorded. |
| FR-11 | Price tracing | Allow the recorded price to be looked up at a past moment or over a period, by exchange and trading pair, with its time, quotation currency, and any recording gaps. |

## 7. Business rules

- Every market quotation must identify its originating exchange and trading pair.
- Comparisons must use the same asset, price definition, and quotation currency. The price definition is the latest traded price, and the common quotation currency is IDR.
- BTC/USDT prices are converted to IDR using the latest traded USDT/IDR price from the same exchange.
- Binance and Tokocrypto share one market for the candidate trading pairs. Show both exchanges, label the shared market, and never present them as a price difference.
- BTC/IDR, BTC/USDT, and USDT/IDR are candidate trading pairs, subject to availability at each exchange.
- Any converted price must retain its original quotation and the conversion rate or time associated with that conversion. If the conversion rate is unavailable or stale, the converted price must be marked accordingly.
- Market data from one exchange must retain its own freshness and availability status.
- A last-known price may remain visible during a disruption when it is clearly marked as stale or unavailable, along with its last-update time.
- A recovered market quotation may be marked current once reliable data has been restored and its freshness has been determined.
- Price history begins when recording starts and is kept permanently. Earlier prices are not included.
- Recorded prices must retain the original quotation. Converted historical values must use the conversion rate recorded for that time.
- The price at a past moment is the last recorded trade at or before it. If a recording gap makes that price uncertain, the result must say so.

## 8. Acceptance criteria

| ID | Scenario | Expected business outcome |
| --- | --- | --- |
| AC-01 | A customer opens the market view. | The customer receives the latest available BTC and USDT quotations for supported pairs, with exchange names, currencies, and update times. |
| AC-02 | The price of BTC changes on an exchange while a customer is viewing it. | The displayed quotation updates within the agreed update latency target. |
| AC-03 | Two exchanges quote BTC in different currencies. | The customer can compare their equivalent prices when a valid conversion rate is available. Otherwise, values retain their original currencies and comparison availability is clear. |
| AC-04 | An exchange stops providing current market data. | Its affected quotations become stale or unavailable within the agreed detection target. Valid quotations from other exchanges remain available. |
| AC-05 | Market updates are missed or an exchange disconnects. | The affected market view communicates degraded freshness until reliable market information is restored. |
| AC-06 | The interrupted exchange recovers. | Its current market quotations become available again, including updated timestamps and availability status. |
| AC-07 | Several customers follow the same market simultaneously. | Each receives the latest available market changes within the agreed service targets. |
| AC-08 | A Client operator investigates a disruption. | The operator can identify the affected exchange, the freshness of its data, and the recovery status. |
| AC-13 | A user requests the price at a past moment since recording began. | The last trade at or before that moment is returned with its time, exchange, trading pair, and currency. |
| AC-14 | Price recording was interrupted. | The missing period is repaired or clearly shown as a gap, with its level of detail. |
| AC-15 | The price history store is unavailable. | Live prices remain available. Recording catches up afterwards without lost or duplicate records. |
| AC-16 | The price history store is lost. | History is restored from backup within the agreed recovery limits. |

AC-09 to AC-12 are proposed in the [system analysis](docs/ANALYSIS.md#acceptance-criteria) and are not yet part of these requirements.

## 9. Business success metrics

Targets marked "working" were agreed on 2026-12-19 for design and testing. They still require validation against real exchange data and customer workload. Targets marked TBD require agreement with the business.

| Metric | Measurement | Target |
| --- | --- | --- |
| Market data freshness | Age of the latest valid quotation when shown to a customer | TBD |
| Customer update latency | Elapsed time from Client receiving a price update to customer-visible delivery. The exchange's own delay is reported separately. | 95% within 1 second (working) |
| Market data availability | Percentage of time supported markets have valid, current quotations | TBD |
| Disruption detection time | Elapsed time from loss of reliable market data to visible degradation status | Within 10 seconds (working) |
| Recovery time | Elapsed time from a source becoming available to reliable market data being restored | Within 30 seconds (working) |
| Customer capacity | Number of simultaneous market-data consumers served within the update latency target | 1,000 (working) |
| Cost per active customer | Market data delivery operating cost divided by active consumers in the same period | TBD |
| History completeness | Percentage of minutes since recording began that were recorded or repaired, per quotation | TBD |
| History retention | Period for which recorded prices are kept | Permanent |

## 10. Scope

### Included

- BTC and USDT market price aggregation from the three named exchanges.
- Live market price distribution and cross-exchange comparison.
- Currency normalization, data freshness, and exchange availability status.
- Operational visibility and recovery of interrupted market information.
- Permanent recording of market prices from the start of recording, and lookup of past prices.

### Outside current scope

- Placing or executing cryptocurrency trades, including automated arbitrage.
- Customer account balances, deposits, withdrawals, and custody.
- Prices from before recording started.
- Analytics built on price history, such as indicators and forecasts, trading recommendations, and full order-book depth.

## 11. Business decisions

### Agreed on 2026-12-19

| Decision | Outcome |
| --- | --- |
| Price definition | Latest traded price |
| Reference currency | IDR |
| Conversion rate source | Latest traded USDT/IDR price from the same exchange |
| Binance and Tokocrypto | Show both, label them as a shared market, and never present them as a price difference |
| Service targets | The working targets for update latency, disruption detection, recovery, and capacity in section 9 |
| Price history | Record from the start of recording and keep permanently |

### Still open

- Confirm which BTC and USDT trading pairs to include for each exchange. All three candidate pairs were listed on all three exchanges on 2026-12-19, and the design assumes all of them.
- Agree the remaining targets in section 9: freshness, availability, cost, and history completeness.
- Agree how old a price or conversion rate may be before it is left out of comparisons.
- Confirm whether customers, operators, or both may view price history.
- Confirm that each exchange permits Client to store its prices permanently and redistribute them.

## 12. Reference

[Coinbase Exchange WebSocket channel documentation](https://docs.cdp.coinbase.com/exchange/websocket-feed/channels) provides the original conceptual example for live market updates, missed-message detection, and recovery. The Client business scenario uses Indodax, Binance, and Tokocrypto as its intended market data sources.
