//! JSON bodies of the customer contract.
//!
//! Bodies are encoded once per subscription shape and shared by every stream.
//! Only the small head (`seq`, time) differs per stream, so each body here is
//! the remainder of a JSON object whose opening was written by the caller.

use chrono::{DateTime, SecondsFormat, Utc};
use rust_decimal::Decimal;
use serde::{Serialize, Serializer, ser::SerializeMap};

use crate::{
    market::{Market, PRICE_TYPE, Reason, Status},
    state::view::{Basis, Comparison, Converted, MarketView, Member, RATE_ID, RateView},
};

/// What a customer asked for. Streams with equal selections share encodings.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct Selection {
    /// Bit `i` selects market `i`.
    pub markets: u64,
    /// Include IDR conversions and the reference rate.
    pub convert: bool,
}

impl Selection {
    pub fn all(market_count: usize) -> Self {
        Self { markets: u64::MAX >> (64 - market_count), convert: true }
    }

    pub fn has(&self, market: usize) -> bool {
        self.markets >> market & 1 == 1
    }

    fn indices(self, count: usize) -> impl Iterator<Item = usize> {
        (0..count).filter(move |&i| self.has(i))
    }
}

pub fn time(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Millis, true)
}

fn ser_time<S: Serializer>(at: &DateTime<Utc>, s: S) -> Result<S::Ok, S::Error> {
    s.serialize_str(&time(*at))
}

fn ser_opt_time<S: Serializer>(at: &Option<DateTime<Utc>>, s: S) -> Result<S::Ok, S::Error> {
    match at {
        Some(at) => ser_time(at, s),
        None => s.serialize_none(),
    }
}

#[derive(Serialize)]
struct SnapshotBody<'a> {
    quotes: Vec<QuoteBody<'a>>,
    exchanges: Vec<ExchangeBody<'a>>,
    rates: Vec<RateBody<'a>>,
    comparison: Vec<ComparisonBody<'a>>,
}

#[derive(Serialize)]
struct QuoteBody<'a> {
    market: &'a str,
    exchange: &'a str,
    base: &'a str,
    quote: &'a str,
    price_type: &'static str,
    price: Option<Decimal>,
    version: Option<u64>,
    #[serde(serialize_with = "ser_opt_time")]
    source_time: Option<DateTime<Utc>>,
    #[serde(serialize_with = "ser_opt_time")]
    received_at: Option<DateTime<Utc>>,
    #[serde(serialize_with = "ser_opt_time")]
    last_trade_at: Option<DateTime<Utc>>,
    status: Status,
    reason: Option<Reason>,
    converted: Option<ConvertedBody<'a>>,
}

#[derive(Serialize)]
struct ConvertedBody<'a> {
    currency: &'static str,
    value: Option<Decimal>,
    rate: RateBody<'a>,
    status: Status,
}

#[derive(Serialize)]
pub struct ExchangeBody<'a> {
    id: &'a str,
    name: &'a str,
    status: Status,
    reason: Option<Reason>,
    #[serde(serialize_with = "ser_time")]
    since: DateTime<Utc>,
}

#[derive(Serialize)]
struct RateBody<'a> {
    id: &'static str,
    value: Option<Decimal>,
    method: &'static str,
    inputs: Vec<&'a str>,
    #[serde(serialize_with = "ser_opt_time")]
    computed_at: Option<DateTime<Utc>>,
    status: Status,
    reason: Option<Reason>,
}

#[derive(Serialize)]
struct ComparisonBody<'a> {
    asset: &'a str,
    price_type: &'static str,
    currency: &'a str,
    basis: Basis,
    min: Option<MemberBody<'a>>,
    max: Option<MemberBody<'a>>,
    spread: Option<Decimal>,
    members: Vec<MemberBody<'a>>,
    members_excluded: Vec<ExcludedBody<'a>>,
}

#[derive(Serialize)]
struct MemberBody<'a> {
    market: &'a str,
    price: Decimal,
    converted: bool,
}

#[derive(Serialize)]
struct ExcludedBody<'a> {
    market: &'a str,
    status: Status,
    reason: Option<Reason>,
}

#[derive(Serialize)]
pub struct MarketBody<'a> {
    market: &'a str,
    exchange: &'a str,
    base: &'a str,
    quote: &'a str,
    price_type: &'static str,
    venue_symbol: &'a str,
}

pub fn market(m: &Market) -> MarketBody<'_> {
    MarketBody {
        market: &m.id,
        exchange: &m.exchange,
        base: &m.base,
        quote: &m.quote,
        price_type: PRICE_TYPE,
        venue_symbol: &m.venue_symbol,
    }
}

pub fn exchanges(view: &MarketView, selection: Selection) -> Vec<ExchangeBody<'_>> {
    view.exchanges
        .iter()
        .enumerate()
        .filter(|(x, _)| serves(view, selection, *x))
        .map(|(_, e)| ExchangeBody { id: &e.id, name: &e.name, status: e.status, reason: e.reason, since: e.since })
        .collect()
}

fn serves(view: &MarketView, selection: Selection, exchange: usize) -> bool {
    selection.indices(view.markets.len()).any(|m| view.markets[m].exchange_idx == exchange)
}

fn rate(view: &MarketView) -> RateBody<'_> {
    let RateView { value, inputs, computed_at, status, reason } = &view.rate;
    RateBody {
        id: RATE_ID,
        value: *value,
        method: "median",
        inputs: inputs.iter().map(|&i| view.markets[i].id.as_str()).collect(),
        computed_at: *computed_at,
        status: *status,
        reason: *reason,
    }
}

fn comparison<'a>(view: &'a MarketView, group: &'a Comparison) -> ComparisonBody<'a> {
    let member = |m: &Member| MemberBody { market: &view.markets[m.market].id, price: m.price, converted: m.converted };
    ComparisonBody {
        asset: &group.asset,
        price_type: PRICE_TYPE,
        currency: &group.currency,
        basis: group.basis,
        min: group.min().map(member),
        max: group.max().map(member),
        spread: group.spread(),
        members: group.members.iter().map(member).collect(),
        members_excluded: group
            .excluded
            .iter()
            .map(|(m, status, reason)| ExcludedBody { market: &view.markets[*m].id, status: *status, reason: *reason })
            .collect(),
    }
}

/// Full state, without the leading `{`.
pub fn snapshot(view: &MarketView, selection: Selection) -> String {
    let groups = view.comparisons(selection.convert);
    let body = SnapshotBody {
        quotes: selection
            .indices(view.markets.len())
            .map(|i| {
                let (m, q) = (&view.markets[i], &view.quotes[i]);
                let converted = selection.convert.then(|| view.converted(i)).flatten();
                QuoteBody {
                    market: &m.id,
                    exchange: &m.exchange,
                    base: &m.base,
                    quote: &m.quote,
                    price_type: PRICE_TYPE,
                    price: q.trade.as_ref().map(|t| t.price),
                    version: q.trade.as_ref().and_then(|t| t.version),
                    source_time: q.trade.as_ref().map(|t| t.source_time),
                    received_at: q.trade.as_ref().map(|t| t.received_at),
                    last_trade_at: q.trade.as_ref().map(|t| t.source_time),
                    status: q.status,
                    reason: q.reason,
                    converted: converted.map(|c| ConvertedBody {
                        currency: "IDR",
                        value: c.value,
                        rate: rate(view),
                        status: c.status,
                    }),
                }
            })
            .collect(),
        exchanges: exchanges(view, selection),
        rates: if selection.convert { vec![rate(view)] } else { Vec::new() },
        comparison: groups
            .iter()
            .filter(|g| selection.indices(view.markets.len()).any(|m| g.contains(m)))
            .map(|g| comparison(view, g))
            .collect(),
    };
    tail(&body)
}

/// Serializes as a JSON object, keeping the order of the pairs.
struct Object<'a, T>(Vec<(&'a str, T)>);

impl<T> Object<'_, T> {
    fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
}

impl<T: Serialize> Serialize for Object<'_, T> {
    fn serialize<S: Serializer>(&self, s: S) -> Result<S::Ok, S::Error> {
        let mut map = s.serialize_map(Some(self.0.len()))?;
        for (k, v) in &self.0 {
            map.serialize_entry(k, v)?;
        }
        map.end()
    }
}

#[derive(Serialize)]
struct UpdateBody<'a> {
    #[serde(skip_serializing_if = "Object::is_empty")]
    q: Object<'a, QuoteDelta>,
    #[serde(skip_serializing_if = "Object::is_empty")]
    x: Object<'a, StatusDelta>,
    #[serde(skip_serializing_if = "Object::is_empty")]
    c: Object<'a, ConvertedDelta>,
    #[serde(skip_serializing_if = "Object::is_empty")]
    fx: Object<'a, RateDelta<'a>>,
}

#[derive(Serialize)]
struct QuoteDelta {
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    trade: Option<TradeDelta>,
    #[serde(flatten, skip_serializing_if = "Option::is_none")]
    status: Option<StatusDelta>,
}

#[derive(Serialize)]
struct TradeDelta {
    p: Decimal,
    v: Option<u64>,
    t: i64,
}

#[derive(Serialize)]
struct StatusDelta {
    s: Status,
    r: Option<Reason>,
}

#[derive(Serialize)]
struct ConvertedDelta {
    cv: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    rv: Option<Decimal>,
    #[serde(skip_serializing_if = "Option::is_none")]
    s: Option<Status>,
}

#[derive(Serialize)]
struct RateDelta<'a> {
    v: Option<Decimal>,
    t: Option<i64>,
    i: Vec<&'a str>,
    s: Status,
    r: Option<Reason>,
}

/// Changes from `old` to `new`, without the leading `{`. `None` when this
/// selection sees no change.
pub fn update(old: &MarketView, new: &MarketView, selection: Selection) -> Option<String> {
    let markets = &new.markets;
    let (mut q, mut c) = (Vec::new(), Vec::new());
    for i in selection.indices(markets.len()) {
        let (a, b) = (&old.quotes[i], &new.quotes[i]);
        let trade = b.trade.as_ref().filter(|t| {
            let key = |t: &crate::market::Trade| (t.price, t.version, t.source_time);
            a.trade.as_ref().map(key) != Some(key(t))
        });
        let delta = QuoteDelta {
            trade: trade.map(|t| TradeDelta { p: t.price, v: t.version, t: t.source_time.timestamp_millis() }),
            status: ((a.status, a.reason) != (b.status, b.reason)).then_some(StatusDelta { s: b.status, r: b.reason }),
        };
        if delta.trade.is_some() || delta.status.is_some() {
            q.push((markets[i].id.as_str(), delta));
        }
        if !selection.convert {
            continue;
        }
        if let (Some(a), Some(b)) = (old.converted(i), new.converted(i))
            && a != b
        {
            let Converted { value, status } = b;
            c.push((
                markets[i].id.as_str(),
                ConvertedDelta {
                    cv: value,
                    rv: new.rate.value.filter(|v| old.rate.value != Some(*v)),
                    s: (a.status != status).then_some(status),
                },
            ));
        }
    }
    let x = old
        .exchanges
        .iter()
        .zip(&new.exchanges)
        .enumerate()
        .filter(|(i, (a, b))| (a.status, a.reason) != (b.status, b.reason) && serves(new, selection, *i))
        .map(|(_, (_, b))| (b.id.as_str(), StatusDelta { s: b.status, r: b.reason }))
        .collect();
    let fx = if selection.convert && old.rate != new.rate {
        let r = rate(new);
        let t = r.computed_at.map(|t| t.timestamp_millis());
        vec![(RATE_ID, RateDelta { v: r.value, t, i: r.inputs, s: r.status, r: r.reason })]
    } else {
        Vec::new()
    };
    let body = UpdateBody { q: Object(q), x: Object(x), c: Object(c), fx: Object(fx) };
    let empty = body.q.is_empty() && body.x.is_empty() && body.c.is_empty() && body.fx.is_empty();
    (!empty).then(|| tail(&body))
}

fn tail(body: &impl Serialize) -> String {
    let mut json = serde_json::to_string(body).expect("wire types always serialize");
    json.remove(0);
    json
}
