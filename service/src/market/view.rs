//! What customers see: IDR values, comparison eligibility and the cross-exchange comparison.

use std::sync::Arc;

use chrono::{DateTime, SecondsFormat, Utc};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Serialize, Serializer};
use utoipa::ToSchema;

use super::{
    Catalog, IDR, QuoteIdx, Reason, Status, Trade, TradeOrder,
    store::{QuoteState, delta},
};
use crate::config::MarketConfig;

#[derive(Clone, Debug)]
pub struct MarketView {
    pub generated_at: DateTime<Utc>,
    pub quotes: Vec<QuoteView>,
    pub comparisons: Vec<ComparisonView>,
}

/// One pair on one exchange: its latest price and whether it can be trusted now (FR-02, FR-06).
#[derive(Clone, Debug, Serialize, ToSchema)]
#[schema(as = Quote)]
#[serde(rename_all = "camelCase")]
pub struct QuoteView {
    /// Where the price comes from.
    #[schema(value_type = String, example = "binance")]
    pub exchange: Arc<str>,
    /// Asset and quote currency. With `exchange`, this identifies the quotation.
    #[schema(example = "BTC/USDT")]
    pub pair: String,
    /// The asset being priced.
    #[schema(example = "BTC")]
    pub base: String,
    /// The currency of `price`.
    #[schema(example = "USDT")]
    pub quote: String,
    /// Latest traded price, with every digit the exchange reported: a decimal string in the `quote`
    /// currency. Null until a first trade is known; that is never a price of zero. It remains
    /// after an interruption, so check `status` before calling it live.
    #[schema(required, example = "47185.94")]
    pub price: Option<String>,
    /// How `price` is defined.
    pub price_type: PriceType,
    /// Whether the feed is confirmed to be working. A quiet market stays `current`; see
    /// `lastTradeAt` for the age of the price.
    pub status: Status,
    /// Why the quotation is not current. Null when it is.
    #[schema(required)]
    pub status_reason: Option<Reason>,
    /// When `status` last changed.
    #[serde(serialize_with = "time_ms")]
    pub status_since: DateTime<Utc>,
    /// When the exchange made the trade behind `price`. Null without a price.
    #[schema(required)]
    #[serde(serialize_with = "optional_time_ms")]
    pub last_trade_at: Option<DateTime<Utc>>,
    /// When the feed was last known to be working. Null until it is first confirmed. A change to
    /// this field alone is not sent as an `update`.
    #[schema(required)]
    #[serde(serialize_with = "optional_time_ms")]
    pub feed_confirmed_at: Option<DateTime<Utc>>,
    /// Exchanges with the same group share one market. Never present a price difference between
    /// them.
    #[schema(example = "binance-shared")]
    pub liquidity_group: String,
    /// Whether this price takes part in `comparisons`: current, traded recently (60 s by default)
    /// and with a usable rupiah value.
    pub comparable: bool,
    /// Value in rupiah. Null without a price.
    #[schema(required)]
    pub idr: Option<IdrView>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum PriceType {
    LastTrade,
}

/// `direct`: quoted in rupiah by the exchange. `converted`: calculated with the same exchange's
/// USDT/IDR price.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum Method {
    Direct,
    Converted,
}

impl QuoteView {
    /// Whether viewers need to be told. Routine feed confirmations alone are not news.
    pub fn differs_from(&self, other: &Self) -> bool {
        self.price != other.price
            || self.last_trade_at != other.last_trade_at
            || self.status != other.status
            || self.status_reason != other.status_reason
            || self.status_since != other.status_since
            || self.comparable != other.comparable
            || self.idr != other.idr
    }
}

/// The rupiah value of a live price, with the rate it was calculated with (FR-04).
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
#[schema(as = IdrValue)]
#[serde(rename_all = "camelCase")]
pub struct IdrView {
    /// Whole rupiah, rounded half up. Null when no rate is known. Not to be relied on unless
    /// `usable` is true.
    #[schema(required, example = "871524312")]
    pub value: Option<String>,
    pub method: Method,
    /// Rupiah per unit of the quote currency. Null for `direct`, or when unknown.
    #[schema(required, example = "18470")]
    pub rate: Option<String>,
    /// The exchange that `rate` comes from; always the quotation's own.
    #[schema(required, value_type = Option<String>, example = "binance")]
    pub rate_exchange: Option<Arc<str>>,
    /// When the trade behind `rate` was made.
    #[schema(required)]
    #[serde(serialize_with = "optional_time_ms")]
    pub rate_trade_at: Option<DateTime<Utc>>,
    /// Whether the conversion can be trusted. About the rate only: the price itself may still be
    /// interrupted.
    pub usable: bool,
    /// Why the rate is not usable. Null when it is.
    #[schema(required)]
    pub reason: Option<RateIssue>,
}

/// Why a conversion rate cannot be used. `rate_missing`: no rate is known.
/// `rate_interrupted`: the rate's own feed is not current (live prices only).
/// `rate_too_old`: last traded more than 5 minutes before (default).
/// `rate_uncertain`: a recording gap may hide a newer rate (history only).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RateIssue {
    RateMissing,
    RateInterrupted,
    RateTooOld,
    RateUncertain,
}

/// Lowest and highest price of one asset across independent markets (FR-05). Exchanges that share
/// a market count once.
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
#[schema(as = Comparison)]
#[serde(rename_all = "camelCase")]
pub struct ComparisonView {
    #[schema(example = "BTC")]
    pub asset: String,
    /// Currency of every value in the comparison.
    #[schema(example = "IDR")]
    pub currency: &'static str,
    /// Whether at least two independent markets have a comparable price. When false, the four
    /// result fields are null.
    pub available: bool,
    /// Why there is no comparison. Null when there is one.
    #[schema(required)]
    pub reason: Option<ComparisonIssue>,
    #[schema(required)]
    pub lowest: Option<Side>,
    #[schema(required)]
    pub highest: Option<Side>,
    /// `highest` minus `lowest`, in whole rupiah.
    #[schema(required, example = "312312")]
    pub difference: Option<String>,
    /// `difference` as a percentage of `lowest`, with two decimals.
    #[schema(required, example = "0.04")]
    pub difference_percent: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ComparisonIssue {
    NoComparablePrice,
    OnlyOneIndependentMarket,
}

/// One end of a comparison.
#[derive(Clone, Debug, PartialEq, Serialize, ToSchema)]
#[schema(as = ComparisonSide)]
pub struct Side {
    /// Every exchange that shares this price's market.
    #[schema(value_type = Vec<String>, example = json!(["binance", "tokocrypto"]))]
    pub exchanges: Vec<Arc<str>>,
    /// Whole rupiah.
    #[schema(example = "871524312")]
    pub value: String,
    pub method: Method,
}

/// Exact conversion, rounded to whole rupiah only here, at output.
pub fn convert_to_idr(price: Decimal, rate: Decimal) -> Decimal {
    whole(price.checked_mul(rate).unwrap_or(Decimal::MAX))
}

fn whole(value: Decimal) -> Decimal {
    value.round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
}

pub fn decimal(value: Decimal) -> String {
    value.normalize().to_string()
}

struct Candidate<'a> {
    group: &'a str,
    exchange: Arc<str>,
    direct: bool,
    trade: &'a Trade,
    idr: Decimal,
}

impl Candidate<'_> {
    /// Direct prices first because they carry no rate error, then the newest trade.
    fn preference(&self) -> (bool, u64, DateTime<Utc>) {
        let id = match self.trade.order {
            TradeOrder::Id(id) | TradeOrder::Sequence(id) => id,
            TradeOrder::TimeOnly => 0,
        };
        (self.direct, id, self.trade.time)
    }
}

pub(super) fn build(
    catalog: &Catalog,
    states: &[QuoteState],
    config: &MarketConfig,
    now: DateTime<Utc>,
) -> MarketView {
    let mut quotes = Vec::with_capacity(catalog.len());
    let mut candidates: Vec<(&str, Candidate)> = Vec::new();
    let mut assets: Vec<&str> = Vec::new();

    for (idx, q) in catalog.iter() {
        if !assets.contains(&q.base.as_str()) {
            assets.push(&q.base);
        }
        let state = &states[idx.0];
        let mut value = None;
        let idr = state.last.as_ref().map(|trade| {
            let (view, converted) = idr_view(catalog, states, config, idx, trade, now);
            value = converted;
            view
        });
        let recent = |t: &Trade| now - t.time <= delta(config.max_trade_age);
        let eligible = state
            .last
            .as_ref()
            .filter(|t| state.status == Status::Current && recent(t))
            .filter(|_| idr.as_ref().is_some_and(|i| i.usable))
            .zip(value);
        if let Some((trade, idr)) = eligible {
            candidates.push((
                &q.base,
                Candidate {
                    group: &q.liquidity_group,
                    exchange: q.exchange.clone(),
                    direct: q.quote == IDR,
                    trade,
                    idr,
                },
            ));
        }
        quotes.push(QuoteView {
            exchange: q.exchange.clone(),
            pair: q.pair.clone(),
            base: q.base.clone(),
            quote: q.quote.clone(),
            price: state.last.as_ref().map(|t| decimal(t.price)),
            price_type: PriceType::LastTrade,
            status: state.status,
            status_reason: state.reason,
            status_since: state.status_since,
            last_trade_at: state.last.as_ref().map(|t| t.time),
            feed_confirmed_at: state.confirmed_at,
            liquidity_group: q.liquidity_group.clone(),
            comparable: eligible.is_some(),
            idr,
        });
    }

    let comparisons = assets
        .into_iter()
        .map(|asset| {
            let of_asset = candidates
                .iter()
                .filter(|(base, _)| *base == asset)
                .map(|(_, c)| c)
                .collect();
            compare(asset, of_asset)
        })
        .collect();

    MarketView {
        generated_at: now,
        quotes,
        comparisons,
    }
}

fn idr_view(
    catalog: &Catalog,
    states: &[QuoteState],
    config: &MarketConfig,
    idx: QuoteIdx,
    trade: &Trade,
    now: DateTime<Utc>,
) -> (IdrView, Option<Decimal>) {
    let q = catalog.get(idx);
    if q.quote == IDR {
        let value = whole(trade.price);
        let view = IdrView {
            value: Some(decimal(value)),
            method: Method::Direct,
            rate: None,
            rate_exchange: None,
            rate_trade_at: None,
            usable: true,
            reason: None,
        };
        return (view, Some(value));
    }
    let rate = q
        .rate
        .map(|r| &states[r.0])
        .and_then(|s| s.last.as_ref().map(|t| (t, s.status)));
    let reason = match rate {
        None => Some(RateIssue::RateMissing),
        Some((_, status)) if status != Status::Current => Some(RateIssue::RateInterrupted),
        Some((rate, _)) if now - rate.time > delta(config.max_rate_age) => {
            Some(RateIssue::RateTooOld)
        }
        Some(_) => None,
    };
    let value = rate.map(|(r, _)| convert_to_idr(trade.price, r.price));
    let view = IdrView {
        value: value.map(decimal),
        method: Method::Converted,
        rate: rate.map(|(r, _)| decimal(r.price)),
        rate_exchange: rate.map(|_| q.exchange.clone()),
        rate_trade_at: rate.map(|(r, _)| r.time),
        usable: reason.is_none(),
        reason,
    };
    (view, value)
}

/// Compares independent markets. Exchanges in one liquidity group count once.
fn compare(asset: &str, candidates: Vec<&Candidate>) -> ComparisonView {
    let mut groups: Vec<(&Candidate, Side)> = Vec::new();
    let mut names: Vec<&str> = candidates.iter().map(|c| c.group).collect();
    names.sort_unstable();
    names.dedup();
    for name in names {
        let members = || candidates.iter().filter(|c| c.group == name);
        let Some(best) = members().max_by_key(|c| c.preference()) else {
            continue;
        };
        let exchanges = members()
            .filter(|c| c.direct == best.direct)
            .map(|c| c.exchange.clone())
            .collect();
        groups.push((
            best,
            Side {
                exchanges,
                value: decimal(best.idr),
                method: if best.direct {
                    Method::Direct
                } else {
                    Method::Converted
                },
            },
        ));
    }
    groups.sort_by_key(|(c, _)| c.idr);

    let mut view = ComparisonView {
        asset: asset.to_owned(),
        currency: IDR,
        available: false,
        reason: None,
        lowest: None,
        highest: None,
        difference: None,
        difference_percent: None,
    };
    match groups.as_slice() {
        [] => view.reason = Some(ComparisonIssue::NoComparablePrice),
        [_] => view.reason = Some(ComparisonIssue::OnlyOneIndependentMarket),
        [(low, low_side), .., (high, high_side)] => {
            let difference = high.idr - low.idr;
            view.available = true;
            view.lowest = Some(low_side.clone());
            view.highest = Some(high_side.clone());
            view.difference = Some(decimal(difference));
            view.difference_percent = (difference * Decimal::ONE_HUNDRED)
                .checked_div(low.idr)
                .map(|p| format!("{:.2}", p.round_dp(2)));
        }
    }
    view
}

pub fn time_ms<S: Serializer>(at: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&at.to_rfc3339_opts(SecondsFormat::Millis, true))
}

pub fn optional_time_ms<S: Serializer>(
    at: &Option<DateTime<Utc>>,
    s: S,
) -> Result<S::Ok, S::Error> {
    match at {
        Some(at) => time_ms(at, s),
        None => s.serialize_none(),
    }
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use tokio::sync::mpsc;

    use super::*;
    use crate::{config::Config, market::Market};

    fn at(second: i64) -> DateTime<Utc> {
        Utc.timestamp_opt(1_800_000_000 + second, 0).unwrap()
    }

    struct Fixture(Market);

    impl Fixture {
        fn new() -> Self {
            let config = Config::parse(include_str!("../../config/default.toml")).unwrap();
            let (tx, _) = mpsc::unbounded_channel();
            let catalog = Arc::new(Catalog::from_config(&config));
            let silence = config.feeds.silence_timeout;
            Self(Market::new(catalog, config.market, silence, tx, at(0)))
        }

        fn trade(&self, exchange: &str, pair: &str, price: &str, id: u64, second: i64) -> &Self {
            let quote = self.0.catalog().find(exchange, pair).unwrap();
            let trade = Trade {
                order: TradeOrder::Id(id),
                price: price.parse().unwrap(),
                quantity: Decimal::ONE,
                time: at(second),
            };
            self.0.apply(quote, trade, at(second));
            self.0.confirm(quote, at(second));
            self
        }

        fn quote(&self, exchange: &str, pair: &str, second: i64) -> QuoteView {
            self.0
                .view(at(second))
                .quotes
                .into_iter()
                .find(|q| &*q.exchange == exchange && q.pair == pair)
                .unwrap()
        }

        fn btc(&self, second: i64) -> ComparisonView {
            self.0.view(at(second)).comparisons.remove(0)
        }
    }

    #[test]
    fn ac03_converts_exactly_with_the_same_exchange_rate() {
        let f = Fixture::new();
        f.trade("binance", "BTC/USDT", "47185.94", 1, 0)
            .trade("indodax", "USDT/IDR", "18478", 1, 0);
        let quote = f.quote("binance", "BTC/USDT", 0);
        let idr = quote.idr.unwrap();
        assert_eq!(quote.price.as_deref(), Some("47185.94"));
        assert_eq!((idr.value, idr.usable), (None, false));
        assert_eq!(idr.reason, Some(RateIssue::RateMissing));

        f.trade("binance", "USDT/IDR", "18470", 1, 0);
        let idr = f.quote("binance", "BTC/USDT", 0).idr.unwrap();
        // 47185.94 * 18470 = 871524311.80
        assert_eq!(idr.value.as_deref(), Some("871524312"));
        assert_eq!(idr.rate.as_deref(), Some("18470"));
        assert!(idr.usable);
    }

    #[test]
    fn ac09_shared_market_counts_once() {
        let f = Fixture::new();
        f.trade("binance", "BTC/IDR", "871500000", 7, 0).trade(
            "tokocrypto",
            "BTC/IDR",
            "871500000",
            7,
            0,
        );
        let only = f.btc(0);
        assert!(!only.available);
        assert_eq!(only.reason, Some(ComparisonIssue::OnlyOneIndependentMarket));

        f.trade("indodax", "BTC/IDR", "871212000", 1, 0);
        let both = f.btc(0);
        assert_eq!(both.difference.as_deref(), Some("288000"));
        assert_eq!(both.difference_percent.as_deref(), Some("0.03"));
        assert_eq!(&*both.lowest.unwrap().exchanges[0], "indodax");
        let high: Vec<_> = both.highest.unwrap().exchanges;
        assert_eq!(high, ["binance".into(), "tokocrypto".into()]);
    }

    #[test]
    fn prefers_direct_prices_then_falls_back_to_converted() {
        let f = Fixture::new();
        f.trade("indodax", "BTC/IDR", "100", 1, 70)
            .trade("binance", "BTC/IDR", "101", 1, 0)
            .trade("binance", "BTC/USDT", "10", 1, 70)
            .trade("binance", "USDT/IDR", "11", 1, 30);
        assert_eq!(f.btc(59).highest.unwrap().method, Method::Direct);
        // BTC/IDR is now 70 s old, so the converted price represents the group.
        assert_eq!(f.btc(70).highest.unwrap().method, Method::Converted);
    }

    #[test]
    fn ac10_quiet_market_stays_current_but_leaves_the_comparison() {
        let f = Fixture::new();
        f.trade("indodax", "BTC/IDR", "100", 1, 0);
        assert!(f.quote("indodax", "BTC/IDR", 60).comparable);
        let later = f.quote("indodax", "BTC/IDR", 61);
        assert_eq!(later.status, Status::Current);
        assert!(!later.comparable);
    }

    #[test]
    fn ac11_lost_or_old_rate_leaves_the_original_untouched() {
        let f = Fixture::new();
        f.trade("binance", "USDT/IDR", "18470", 1, 0)
            .trade("binance", "BTC/USDT", "47185.94", 1, 290);
        assert!(f.quote("binance", "BTC/USDT", 300).comparable);
        let old = f.quote("binance", "BTC/USDT", 301);
        assert_eq!(old.idr.unwrap().reason, Some(RateIssue::RateTooOld));
        assert_eq!(old.price.as_deref(), Some("47185.94"));
        assert_eq!(old.status, Status::Current);

        let rate = f.0.catalog().find("binance", "USDT/IDR").unwrap();
        f.0.degrade(rate, Reason::SubscriptionSilent, at(295));
        let interrupted = f.quote("binance", "BTC/USDT", 296);
        assert!(!interrupted.comparable);
        let idr = interrupted.idr.unwrap();
        assert_eq!(idr.reason, Some(RateIssue::RateInterrupted));
    }

    #[test]
    fn a_late_copy_of_the_shared_market_is_not_a_difference() {
        let f = Fixture::new();
        f.trade("binance", "BTC/IDR", "875000000", 8, 1).trade(
            "tokocrypto",
            "BTC/IDR",
            "871000000",
            7,
            0,
        );
        assert_eq!(
            f.btc(1).reason,
            Some(ComparisonIssue::OnlyOneIndependentMarket)
        );
        f.trade("indodax", "BTC/IDR", "870000000", 1, 1);
        // The newest trade represents the shared market.
        assert_eq!(f.btc(1).highest.unwrap().value, "875000000");
    }

    #[test]
    fn equal_prices_and_half_rupiah_are_exact() {
        let f = Fixture::new();
        f.trade("indodax", "BTC/IDR", "871000000", 1, 0).trade(
            "binance",
            "BTC/IDR",
            "871000000",
            1,
            0,
        );
        let same = f.btc(0);
        assert!(same.available);
        assert_eq!(same.difference.as_deref(), Some("0"));
        assert_eq!(same.difference_percent.as_deref(), Some("0.00"));
        assert_eq!(convert_to_idr("0.5".parse().unwrap(), 1.into()), 1.into());
        assert_eq!(convert_to_idr("2.49".parse().unwrap(), 1.into()), 2.into());
    }
}
