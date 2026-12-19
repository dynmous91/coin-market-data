//! Keeps one exchange connected and decides when its quotations can be trusted.

use std::{collections::HashMap, sync::Arc, time::Duration};

use chrono::{DateTime, TimeDelta, Utc};
use futures_util::{SinkExt, StreamExt};
use metrics::{counter, gauge, histogram};
use rust_decimal::Decimal;
use tokio::{
    net::TcpStream,
    sync::mpsc,
    task::JoinHandle,
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};
use tokio_tungstenite::{
    MaybeTlsStream, WebSocketStream, connect_async_with_config,
    tungstenite::{self, Message, protocol::WebSocketConfig},
};
use tokio_util::sync::CancellationToken;

use super::{ExchangeApi, FeedEvent, Protocol, RestError};
use crate::{
    config::{ExchangeConfig, FeedConfig},
    history::RecorderHandle,
    market::{Market, QuoteIdx, Reason, Status, Trade, TradeOrder},
    telemetry::{Throttle, millis},
};

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

const MAX_MESSAGE_BYTES: usize = 1024 * 1024;
const TICK: Duration = Duration::from_millis(250);
const SEND_TIMEOUT: Duration = Duration::from_secs(2);
const REST_RETRY: Duration = Duration::from_secs(1);
const ROTATION_RETRY: Duration = Duration::from_secs(60);
/// An exchange that changes its format would otherwise fill the log.
const LOG_REJECTIONS_EVERY: Duration = Duration::from_secs(10);
const MAX_HELD_TRADES: usize = 10_000;
/// Trades claiming to be further in the future than this are rejected.
const MAX_CLOCK_LEAD: TimeDelta = TimeDelta::seconds(30);
/// Older trades are a fault, not a late replay. History has no place to store an absurd date.
const MAX_TRADE_AGE: TimeDelta = TimeDelta::days(7);

#[derive(Debug, thiserror::Error)]
enum SessionError {
    #[error("connection failed: {0}")]
    Connect(#[from] tungstenite::Error),
    #[error("timed out")]
    Timeout,
    #[error("connection closed")]
    Closed,
    #[error("nothing received")]
    Silent,
    #[error("a subscription stays silent after resubscribing")]
    SubscriptionSilent,
    #[error("refused: {0}")]
    Refused(String),
    #[error("service is stopping")]
    Stopping,
}

impl SessionError {
    fn reason(&self) -> Reason {
        match self {
            Self::Silent | Self::Timeout => Reason::ConnectionSilent,
            Self::SubscriptionSilent => Reason::SubscriptionSilent,
            _ => Reason::ConnectionClosed,
        }
    }
}

/// A connection whose subscriptions are all acknowledged, with anything received meanwhile.
struct Session {
    socket: Socket,
    received: Vec<FeedEvent>,
}

/// What is known about one quotation on the current connection.
struct PairState {
    symbol: String,
    /// Last stream trade, kept across connections to drop duplicates.
    last_order: Option<u64>,
    last_trade_time: Option<DateTime<Utc>>,
    subscribed: bool,
    confirmed: bool,
    quiet_since: Instant,
    /// Wall-clock time until which the stream is known to have been complete.
    complete_until: DateTime<Utc>,
    request_in_flight: bool,
    next_request: Instant,
    /// A trade REST knows about and the stream has not delivered yet.
    suspect: Option<(Trade, Instant)>,
    /// Trades waiting for an implausible price to be confirmed.
    held: Vec<Trade>,
    held_since: Instant,
    resubscribed_at: Option<Instant>,
}

struct RestReply {
    quote: QuoteIdx,
    result: Result<Option<Trade>, RestError>,
}

pub struct FeedRunner<P> {
    exchange: String,
    url: String,
    rotate_after: Option<Duration>,
    config: FeedConfig,
    protocol: Option<P>,
    api: Arc<ExchangeApi>,
    market: Arc<Market>,
    recorder: RecorderHandle,
    cancel: CancellationToken,
    quotes: Vec<QuoteIdx>,
    pairs: HashMap<QuoteIdx, PairState>,
    /// Connections opened so far. Ties log lines of one connection together.
    connection: u64,
    rejections: Throttle,
    audit_failing_since: Option<Instant>,
}

impl<P: Protocol> FeedRunner<P> {
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        exchange: &ExchangeConfig,
        config: FeedConfig,
        protocol: P,
        symbols: Vec<(QuoteIdx, String)>,
        api: Arc<ExchangeApi>,
        market: Arc<Market>,
        recorder: RecorderHandle,
        cancel: CancellationToken,
    ) -> Self {
        let now = Instant::now();
        Self {
            exchange: exchange.id.clone(),
            url: exchange.ws_url.clone(),
            rotate_after: exchange.rotate_after_ms.map(Duration::from_millis),
            config,
            protocol: Some(protocol),
            api,
            market,
            recorder,
            cancel,
            quotes: symbols.iter().map(|(q, _)| *q).collect(),
            pairs: symbols
                .into_iter()
                .map(|(quote, symbol)| {
                    let state = PairState {
                        symbol,
                        last_order: None,
                        last_trade_time: None,
                        subscribed: false,
                        confirmed: false,
                        quiet_since: now,
                        complete_until: Utc::now(),
                        request_in_flight: false,
                        next_request: now,
                        suspect: None,
                        held: Vec::new(),
                        held_since: now,
                        resubscribed_at: None,
                    };
                    (quote, state)
                })
                .collect(),
            connection: 0,
            rejections: Throttle::new(LOG_REJECTIONS_EVERY),
            audit_failing_since: None,
        }
    }

    pub async fn run(mut self) {
        let mut failures = 0u32;
        loop {
            let Some(protocol) = self.protocol.take() else {
                return; // only empty if a previous attempt was cancelled
            };
            let opened = tokio::select! {
                () = self.cancel.cancelled() => return,
                opened = open_session(protocol, self.url.clone(), self.config.clone()) => opened,
            };
            let (protocol, session) = opened;
            self.protocol = Some(protocol);
            let (error, lasted) = match session {
                Ok(session) => {
                    self.connection += 1;
                    tracing::info!(event = "feed.connected", exchange = %self.exchange, connection = self.connection, "connected");
                    let started = Instant::now();
                    let error = self.run_session(session).await;
                    if started.elapsed() > self.config.reconnect_max {
                        failures = 0;
                    }
                    self.lose_session(&error);
                    (error, Some(started.elapsed()))
                }
                Err(error) => (error, None),
            };
            if self.cancel.is_cancelled() {
                return;
            }
            let delay = self.reconnect_delay(failures);
            failures = failures.saturating_add(1);
            counter!("feed_reconnects_total", "exchange" => self.exchange.clone()).increment(1);
            let retry_in_ms = millis(delay);
            if let Some(lasted) = lasted {
                tracing::warn!(event = "feed.disconnected", exchange = %self.exchange, connection = self.connection, lasted_ms = millis(lasted), %error, retry_in_ms, "disconnected; will reconnect");
            } else {
                tracing::warn!(event = "feed.connect_failed", exchange = %self.exchange, attempt = failures, %error, retry_in_ms, "cannot connect; will retry");
            }
            tokio::select! {
                () = self.cancel.cancelled() => return,
                () = sleep(delay) => {}
            }
        }
    }

    /// 1, 2, 4, 8 and then the maximum, shortened at random so clients do not align.
    fn reconnect_delay(&self, failures: u32) -> Duration {
        Duration::from_secs(1 << failures.min(6))
            .min(self.config.reconnect_max)
            .mul_f64(rand::random_range(0.5..=1.0))
    }

    fn lose_session(&mut self, error: &SessionError) {
        let now = Utc::now();
        self.recorder.interrupted(&self.quotes);
        for (quote, pair) in &mut self.pairs {
            for trade in pair.held.drain(..) {
                self.recorder
                    .missed(*quote, trade.time, trade.time, "unconfirmed_price");
            }
        }
        for quote in &self.quotes {
            self.market.degrade(*quote, error.reason(), now);
        }
    }

    async fn run_session(&mut self, session: Session) -> SessionError {
        let (replies, mut inbox) = mpsc::channel(self.quotes.len().max(1) * 2);
        let mut socket = session.socket;
        let mut connected_at = Instant::now();
        let mut last_inbound = (Instant::now(), Utc::now());
        let mut last_ping = Instant::now();
        let mut rotation: Option<JoinHandle<(P, Result<Session, SessionError>)>> = None;
        let mut rotate_at = self.rotate_after.map(|after| connected_at + after);
        let mut tick = interval(TICK);
        tick.set_missed_tick_behavior(MissedTickBehavior::Delay);

        for pair in self.pairs.values_mut() {
            pair.subscribed = false;
            pair.confirmed = false;
            pair.request_in_flight = false;
            pair.next_request = connected_at;
            pair.suspect = None;
            pair.resubscribed_at = None;
        }
        for event in session.received {
            if let Err(e) = self.handle(event, &mut socket, &mut rotate_at).await {
                return e;
            }
        }

        loop {
            tokio::select! {
                () = self.cancel.cancelled() => {
                    let _ = timeout(SEND_TIMEOUT, socket.close(None)).await;
                    return SessionError::Stopping;
                }
                message = socket.next() => {
                    let message = match message {
                        Some(Ok(message)) => message,
                        Some(Err(e)) => return e.into(),
                        None => return SessionError::Closed,
                    };
                    last_inbound = (Instant::now(), Utc::now());
                    self.market.heard_from(&self.quotes, last_inbound.1);
                    match message {
                        Message::Text(text) => {
                            for event in self.decode(&text) {
                                if let Err(e) = self.handle(event, &mut socket, &mut rotate_at).await {
                                    return e;
                                }
                            }
                        }
                        Message::Close(_) => return SessionError::Closed,
                        _ => {}
                    }
                }
                Some(reply) = inbox.recv() => self.on_rest_reply(reply),
                (protocol, replacement) = async {
                    match rotation.as_mut() {
                        Some(task) => task.await.unwrap_or_else(|e| std::panic::resume_unwind(e.into_panic())),
                        None => std::future::pending().await,
                    }
                } => {
                    rotation = None;
                    match replacement {
                        Ok(next) => {
                            self.connection += 1;
                            tracing::info!(event = "feed.connection.replaced", exchange = %self.exchange, connection = self.connection, "switched to a fresh connection");
                            // Both connections carried the same trades, so nothing is missed;
                            // duplicates are dropped by trade ID.
                            self.protocol = Some(protocol);
                            let mut old = std::mem::replace(&mut socket, next.socket);
                            tokio::spawn(async move { let _ = timeout(SEND_TIMEOUT, old.close(None)).await; });
                            connected_at = Instant::now();
                            rotate_at = self.rotate_after.map(|after| connected_at + after);
                            for event in next.received {
                                if let FeedEvent::Trade { .. } = event
                                    && let Err(e) = self.handle(event, &mut socket, &mut rotate_at).await
                                {
                                    return e;
                                }
                            }
                        }
                        Err(error) => {
                            tracing::warn!(event = "feed.connection.replace_failed", exchange = %self.exchange, connection = self.connection, %error, "could not open a fresh connection");
                            rotate_at = Some(Instant::now() + ROTATION_RETRY);
                        }
                    }
                }
                _ = tick.tick() => {
                    let now = Instant::now();
                    if now - last_inbound.0 > self.config.silence_timeout {
                        return SessionError::Silent;
                    }
                    self.recorder.alive(&self.quotes, last_inbound.1);
                    if now - last_ping >= self.config.ping_interval {
                        last_ping = now;
                        if let Some(ping) = self.protocol.as_mut().map(P::ping)
                            && let Err(e) = send(&mut socket, ping).await
                        {
                            return e;
                        }
                    }
                    if rotation.is_none() && rotate_at.is_some_and(|at| now >= at) {
                        match self.protocol.as_ref().and_then(P::duplicate) {
                            Some(next) => {
                                rotation = Some(tokio::spawn(open_session(next, self.url.clone(), self.config.clone())));
                            }
                            None => rotate_at = None,
                        }
                    }
                    if let Err(e) = self.check_pairs(&mut socket, &replies, last_inbound.1).await {
                        return e;
                    }
                }
            }
        }
    }

    fn decode(&mut self, text: &str) -> Vec<FeedEvent> {
        let Some(protocol) = self.protocol.as_mut() else {
            return Vec::new();
        };
        protocol.decode(text).unwrap_or_else(|error| {
            self.reject("malformed", &error);
            Vec::new()
        })
    }

    fn reject(&mut self, cause: &'static str, detail: &dyn std::fmt::Display) {
        counter!("feed_rejected_total", "exchange" => self.exchange.clone(), "cause" => cause)
            .increment(1);
        if let Some(suppressed) = self.rejections.admit(Instant::now()) {
            tracing::warn!(event = "feed.rejected", exchange = %self.exchange, connection = self.connection, cause, %detail, suppressed, "rejected what the exchange sent");
        }
    }

    async fn handle(
        &mut self,
        event: FeedEvent,
        socket: &mut Socket,
        rotate_at: &mut Option<Instant>,
    ) -> Result<(), SessionError> {
        match event {
            FeedEvent::Send(text) => send(socket, Message::text(text)).await?,
            FeedEvent::Refused(why) => return Err(SessionError::Refused(why)),
            FeedEvent::ShuttingDown => *rotate_at = Some(Instant::now()),
            FeedEvent::Subscribed { quote, recovered } => self.on_subscribed(quote, recovered),
            FeedEvent::Missed(quote) => {
                if let Some(pair) = self.pairs.get(&quote) {
                    let from = pair.last_trade_time.unwrap_or(pair.complete_until);
                    self.on_missed(quote, from.min(pair.complete_until), Utc::now());
                }
            }
            FeedEvent::Trade { quote, trade } => self.on_trade(quote, trade),
        }
        Ok(())
    }

    fn on_subscribed(&mut self, quote: QuoteIdx, recovered: bool) {
        let now = Utc::now();
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return;
        };
        pair.subscribed = true;
        pair.next_request = Instant::now();
        let complete_until = std::mem::replace(&mut pair.complete_until, now);
        if pair.resubscribed_at.is_some() {
            // The connection stayed up, so only this pair's silent period is in doubt.
            if !recovered {
                self.on_missed(quote, complete_until, now);
            }
        } else if recovered {
            self.recorder.continued(quote);
        } else {
            self.recorder.resumed(quote, now);
        }
    }

    fn on_missed(&self, quote: QuoteIdx, from: DateTime<Utc>, to: DateTime<Utc>) {
        let q = self.market.catalog().get(quote);
        counter!("feed_gaps_total", "exchange" => self.exchange.clone(), "pair" => q.pair.clone())
            .increment(1);
        tracing::warn!(event = "feed.trades_missed", exchange = %self.exchange, connection = self.connection, pair = %q.pair, %from, %to, "trades were missed");
        self.recorder.missed(quote, from, to, "missed_trades");
    }

    fn on_trade(&mut self, quote: QuoteIdx, trade: Trade) {
        let now = Utc::now();
        if trade.price <= Decimal::ZERO
            || trade.quantity < Decimal::ZERO
            || trade.time > now + MAX_CLOCK_LEAD
            || trade.time < now - MAX_TRADE_AGE
        {
            let pair = &self.market.catalog().get(quote).pair;
            let detail = format!(
                "{pair}: price {}, quantity {}, time {}",
                trade.price, trade.quantity, trade.time
            );
            self.reject("implausible", &detail);
            return;
        }
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return;
        };
        let order = match trade.order {
            TradeOrder::Id(n) | TradeOrder::Sequence(n) => Some(n),
            TradeOrder::TimeOnly => None,
        };
        if order.is_some() && order <= pair.last_order {
            return; // replayed, or seen on an overlapping connection
        }
        let skipped = match (trade.order, pair.last_order) {
            (TradeOrder::Id(id), Some(last)) => id > last + 1,
            _ => false,
        };
        // Between connections the whole interruption is already recorded as a gap.
        let gap = (skipped && pair.subscribed)
            .then_some(pair.last_trade_time)
            .flatten();
        pair.last_order = order;
        pair.last_trade_time = Some(trade.time);
        pair.quiet_since = Instant::now();
        pair.complete_until = now;
        histogram!("exchange_delay_seconds", "exchange" => self.exchange.clone())
            .record((now - trade.time).num_milliseconds().max(0) as f64 / 1000.0);
        if let Some(from) = gap {
            self.on_missed(quote, from, trade.time);
        }

        let jumped = self
            .market
            .last_price(quote)
            .is_some_and(|last| !self.is_near(trade.price, last));
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return;
        };
        if jumped || !pair.held.is_empty() {
            if pair.held.is_empty() {
                tracing::warn!(event = "feed.price_jump.held", exchange = %self.exchange, pair = %self.market.catalog().get(quote).pair, price = %trade.price, "large price move; confirming");
                pair.held_since = Instant::now();
                pair.next_request = pair.held_since;
            }
            if pair.held.len() < MAX_HELD_TRADES {
                pair.held.push(trade);
            } else {
                let at = trade.time;
                self.recorder.missed(quote, at, at, "unconfirmed_price");
            }
            return;
        }
        self.accept(quote, trade, now);
    }

    fn accept(&mut self, quote: QuoteIdx, trade: Trade, now: DateTime<Utc>) {
        self.recorder.trade(quote, &trade);
        self.market.apply(quote, trade, now);
        if let Some(pair) = self.pairs.get_mut(&quote)
            && pair.subscribed
            && !pair.confirmed
        {
            // A trade pushed after the acknowledgement is by definition the latest.
            pair.confirmed = true;
            self.market.confirm(quote, now);
        }
        if let Some(pair) = self.pairs.get_mut(&quote) {
            pair.resubscribed_at = None;
        }
    }

    fn is_near(&self, price: Decimal, reference: Decimal) -> bool {
        let moved = (price - reference).abs() * Decimal::ONE_HUNDRED;
        moved <= reference * self.config.max_price_jump_percent
    }

    /// Requests missing confirmations, audits quiet pairs and acts on failed audits.
    async fn check_pairs(
        &mut self,
        socket: &mut Socket,
        replies: &mpsc::Sender<RestReply>,
        last_inbound: DateTime<Utc>,
    ) -> Result<(), SessionError> {
        let now = Instant::now();
        for quote in self.quotes.clone() {
            let Some(pair) = self.pairs.get_mut(&quote) else {
                continue;
            };
            if !pair.subscribed {
                let since = pair.resubscribed_at.unwrap_or(now);
                if now - since > self.config.connect_timeout {
                    return Err(SessionError::SubscriptionSilent);
                }
                continue;
            }
            if let Some((trade, since)) = &pair.suspect
                && now - *since >= self.config.audit_grace
            {
                let behind = self.market.is_behind(quote, trade);
                pair.suspect = None;
                pair.quiet_since = now;
                if behind {
                    self.on_silent_subscription(quote, last_inbound, socket)
                        .await?;
                } else {
                    pair.complete_until = last_inbound;
                }
                continue;
            }
            if !pair.held.is_empty() && now - pair.held_since >= self.config.audit_grace {
                pair.confirmed = false;
                self.market
                    .degrade(quote, Reason::PriceUnconfirmed, Utc::now());
            }
            if pair.confirmed
                && pair.suspect.is_none()
                && self.market.status(quote) != Status::Current
            {
                // The market's own clock ran out although this connection survived the pause.
                // Nothing else would ever confirm the pair again.
                pair.confirmed = false;
                pair.next_request = now;
            }
            let wanted = !pair.confirmed
                || !pair.held.is_empty()
                || (pair.suspect.is_none()
                    && now - pair.quiet_since >= self.config.audit_after_quiet);
            if wanted && !pair.request_in_flight && now >= pair.next_request {
                pair.request_in_flight = true;
                let (api, replies) = (self.api.clone(), replies.clone());
                let (symbol, limit) = (pair.symbol.clone(), self.config.rest_timeout);
                tokio::spawn(async move {
                    let result = api.latest_trade(&symbol, limit).await;
                    // The session may have ended; then nobody needs the answer.
                    let _ = replies.send(RestReply { quote, result }).await;
                });
            }
        }
        Ok(())
    }

    /// REST shows a trade the stream never delivered: this pair has silently stopped.
    async fn on_silent_subscription(
        &mut self,
        quote: QuoteIdx,
        last_inbound: DateTime<Utc>,
        socket: &mut Socket,
    ) -> Result<(), SessionError> {
        counter!("feed_audit_mismatches_total", "exchange" => self.exchange.clone()).increment(1);
        self.market
            .degrade(quote, Reason::SubscriptionSilent, Utc::now());
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return Ok(());
        };
        // Recorded now as well as after resubscribing, in case the service stops in between.
        let from = pair.complete_until;
        let repeated = pair.resubscribed_at.is_some();
        pair.resubscribed_at = Some(Instant::now());
        pair.subscribed = false;
        pair.confirmed = false;
        // If the exchange restarted its numbering, old numbers must not block new trades.
        pair.last_order = None;
        self.on_missed(quote, from, last_inbound);
        if repeated {
            return Err(SessionError::SubscriptionSilent);
        }
        let requests = self
            .protocol
            .as_mut()
            .map(|p| p.resubscribe(quote))
            .unwrap_or_default();
        for request in requests {
            send(socket, Message::text(request)).await?;
        }
        Ok(())
    }

    fn on_rest_reply(&mut self, RestReply { quote, result }: RestReply) {
        let (now, wall) = (Instant::now(), Utc::now());
        let available = f64::from(u8::from(result.is_ok()));
        gauge!("audit_available", "exchange" => self.exchange.clone()).set(available);
        // Repeats every second for each pair, so only the start and the end are logged.
        match (&result, self.audit_failing_since) {
            (Err(error), None) => {
                self.audit_failing_since = Some(now);
                tracing::warn!(event = "feed.audit.failed", exchange = %self.exchange, pair = %self.market.catalog().get(quote).pair, %error, "cannot read the latest trade");
            }
            (Ok(_), Some(since)) => {
                self.audit_failing_since = None;
                tracing::info!(event = "feed.audit.recovered", exchange = %self.exchange, duration_ms = millis(now - since), "the latest trade can be read again");
            }
            _ => {}
        }
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return;
        };
        pair.request_in_flight = false;
        let trade = match result {
            Ok(Some(trade)) => trade,
            Ok(None) => {
                pair.next_request = now + self.config.audit_after_quiet;
                return;
            }
            Err(_) => {
                // Losing the cross-check is not evidence that the feed is wrong.
                pair.next_request = now + REST_RETRY;
                pair.quiet_since = now;
                return;
            }
        };
        if !pair.held.is_empty() {
            // REST may lag the stream, so only an equally recent trade settles the question.
            if pair.held.first().is_some_and(|h| trade.time < h.time) {
                pair.next_request = now + REST_RETRY;
                return;
            }
            let held = std::mem::take(&mut pair.held);
            let (near, far): (Vec<_>, Vec<_>) = held
                .iter()
                .partition(|h| self.is_near(h.price, trade.price));
            let (accepted, rejected) = (near.len(), far.len());
            tracing::info!(event = "feed.price_jump.settled", exchange = %self.exchange, pair = %self.market.catalog().get(quote).pair, confirmed_price = %trade.price, accepted, rejected, "the exchange's latest trade settled a large price move");
            for h in held {
                if self.is_near(h.price, trade.price) {
                    self.accept(quote, h, wall);
                } else {
                    counter!("feed_rejected_total", "exchange" => self.exchange.clone(), "cause" => "unconfirmed_price")
                        .increment(1);
                    self.recorder
                        .missed(quote, h.time, h.time, "unconfirmed_price");
                }
            }
        }
        let Some(pair) = self.pairs.get_mut(&quote) else {
            return;
        };
        if !pair.subscribed {
            return; // answered from before a resubscription
        }
        if !pair.confirmed {
            pair.confirmed = true;
            pair.quiet_since = now;
            self.market.apply(quote, trade, wall);
            self.market.confirm(quote, wall);
        } else if self.market.is_behind(quote, &trade) {
            pair.suspect = Some((trade, now));
        } else {
            pair.quiet_since = now;
            pair.complete_until = wall;
        }
    }
}

async fn send(socket: &mut Socket, message: Message) -> Result<(), SessionError> {
    timeout(SEND_TIMEOUT, socket.send(message))
        .await
        .map_err(|_| SessionError::Timeout)?
        .map_err(Into::into)
}

/// Connects and waits until every subscription is acknowledged.
async fn open_session<P: Protocol>(
    mut protocol: P,
    url: String,
    config: FeedConfig,
) -> (P, Result<Session, SessionError>) {
    let limit = config.connect_timeout;
    let result = async {
        let options = WebSocketConfig::default()
            .max_message_size(Some(MAX_MESSAGE_BYTES))
            .max_frame_size(Some(MAX_MESSAGE_BYTES));
        let connecting = connect_async_with_config(&url, Some(options), true);
        let (mut socket, _) = timeout(limit, connecting)
            .await
            .map_err(|_| SessionError::Timeout)??;
        let received = timeout(limit, subscribe(&mut protocol, &mut socket))
            .await
            .map_err(|_| SessionError::Timeout)??;
        Ok(Session { socket, received })
    }
    .await;
    (protocol, result)
}

async fn subscribe<P: Protocol>(
    protocol: &mut P,
    socket: &mut Socket,
) -> Result<Vec<FeedEvent>, SessionError> {
    for request in protocol.open() {
        send(socket, Message::text(request)).await?;
    }
    let mut received = Vec::new();
    let mut acknowledged = 0;
    let mut expected = None;
    while expected.is_none_or(|n| acknowledged < n) {
        let message = socket.next().await.ok_or(SessionError::Closed)??;
        let Message::Text(text) = message else {
            continue;
        };
        // A malformed message here is skipped; a missing acknowledgement then times out.
        let mut requests = 0;
        for event in protocol.decode(&text).unwrap_or_default() {
            match event {
                FeedEvent::Send(request) => {
                    requests += 1;
                    send(socket, Message::text(request)).await?;
                }
                FeedEvent::Refused(why) => return Err(SessionError::Refused(why)),
                FeedEvent::Subscribed { .. } => {
                    acknowledged += 1;
                    received.push(event);
                }
                other => received.push(other),
            }
        }
        if requests > 0 {
            expected = Some(requests); // one acknowledgement per follow-up request
        } else if acknowledged > 0 && expected.is_none() {
            expected = Some(acknowledged); // one acknowledgement covered every pair
        }
    }
    Ok(received)
}
