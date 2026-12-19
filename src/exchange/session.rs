//! One WebSocket connection from handshake to close. Drives a [`Venue`]
//! protocol machine and reports what it learns to the state task.

use std::{collections::HashSet, sync::Arc, time::Duration};

use futures_util::{SinkExt, StreamExt};
use tokio::{
    sync::{broadcast, watch},
    task::JoinSet,
    time::{Instant, MissedTickBehavior, interval, sleep, sleep_until, timeout},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Error as WsError, Message, protocol::WebSocketConfig},
};

use super::{
    Feed,
    limits::Backoff,
    rest::is_rate_limited,
    venue::{Action, Received, VenueError},
};
use crate::{
    market::{ConnId, MarketIdx, Trade},
    state::FeedEvent,
};

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const TIMER: Duration = Duration::from_millis(250);
const MAX_MESSAGE: usize = 1 << 20;
const REST_BACKOFF_CAP: Duration = Duration::from_secs(60);
const REFUSED_COOLDOWN: Duration = Duration::from_secs(60);

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Phase {
    Starting,
    /// Every market has been synced and data is arriving, so this connection
    /// alone can keep the exchange current.
    Ready,
    /// Still serving, but a replacement should take over.
    Retiring,
}

pub struct Session {
    pub feed: Arc<Feed>,
    pub id: ConnId,
    pub lifetime: Duration,
    pub phase: watch::Sender<Phase>,
}

impl Session {
    /// Runs until the connection ends and returns why.
    pub async fn run(self) -> String {
        let mut venue = self.feed.venue();
        let config = WebSocketConfig::default().max_message_size(Some(MAX_MESSAGE));
        let connect = connect_async_with_config(venue.url(), Some(config), true);
        let mut ws = match timeout(CONNECT_TIMEOUT, connect).await {
            Ok(Ok((ws, _))) => ws,
            Ok(Err(e)) => {
                if let WsError::Http(response) = &e
                    && is_rate_limited(response.status().as_u16())
                {
                    self.feed.connect_cooldown.start(REFUSED_COOLDOWN);
                }
                return format!("connect failed: {e}");
            }
            Err(_) => return "connect timed out".into(),
        };
        self.feed.report(FeedEvent::Opened(self.id)).await;

        let mut resync = self.feed.resync.subscribe();
        let mut unsynced: HashSet<MarketIdx> = self.feed.markets.iter().map(|(m, _)| *m).collect();
        let mut fetches: JoinSet<(MarketIdx, Trade)> = JoinSet::new();
        let mut timer = interval(TIMER);
        timer.set_missed_tick_behavior(MissedTickBehavior::Delay);
        let opened = Instant::now();
        let retire_at = sleep_until(opened + self.lifetime);
        tokio::pin!(retire_at);
        let mut last_data = opened;
        let mut has_data = false;
        let mut last_warning: Option<Instant> = None;
        let mut actions = Vec::new();
        venue.on_open(&mut actions);

        loop {
            for action in actions.drain(..) {
                match action {
                    Action::Evidence => {
                        self.feed.report(FeedEvent::Evidence(self.id, last_data)).await;
                    }
                    Action::Trade(market, trade) => self.feed.report(FeedEvent::Trade(market, trade)).await,
                    Action::Synced(market) => {
                        self.feed.report(FeedEvent::Synced(self.id, market)).await;
                        metrics::counter!("resync_total", "exchange" => self.feed.id.clone()).increment(1);
                        unsynced.remove(&market);
                    }
                    Action::Gap(market) => {
                        tracing::warn!(exchange = self.feed.id, connection = %self.id, market, "gap detected");
                        metrics::counter!("gap_detected_total", "exchange" => self.feed.id.clone()).increment(1);
                        self.feed.report(FeedEvent::Gap(self.id, market)).await;
                    }
                    Action::Fetch(market, delay) => {
                        fetches.spawn(fetch(self.feed.clone(), market, delay));
                    }
                    Action::Send(text) => {
                        if let Err(e) = ws.send(Message::text(text)).await {
                            return format!("send failed: {e}");
                        }
                    }
                    Action::Rollover => {
                        self.phase.send_replace(Phase::Retiring);
                    }
                }
            }

            if unsynced.is_empty() && has_data {
                self.phase.send_if_modified(|p| {
                    let starting = *p == Phase::Starting;
                    if starting {
                        *p = Phase::Ready;
                    }
                    starting
                });
            }

            let result = tokio::select! {
                message = ws.next() => match message {
                    Some(Ok(Message::Text(text))) => {
                        // Time the message on arrival, so a backlog in the
                        // state queue cannot make old evidence look fresh.
                        let rx = Received::now();
                        let result = venue.on_message(&text, rx, &mut actions);
                        if actions.contains(&Action::Evidence) {
                            last_data = rx.at;
                            has_data = true;
                        }
                        result
                    }
                    Some(Ok(Message::Close(frame))) => {
                        let reason = frame.map(|f| f.reason.to_string()).unwrap_or_default();
                        if reason.contains(r#""reconnect":false"#) {
                            self.feed.connect_cooldown.start(REFUSED_COOLDOWN);
                        }
                        return format!("closed by exchange: {reason}");
                    }
                    // Protocol pings are answered by the WebSocket library.
                    Some(Ok(_)) => Ok(()),
                    Some(Err(e)) => return format!("read failed: {e}"),
                    None => return "stream ended".into(),
                },
                _ = timer.tick() => {
                    if last_data.elapsed() > self.feed.silence_limit {
                        return "no data: reconnecting".into();
                    }
                    venue.on_timer(Instant::now(), &mut actions)
                }
                Some(done) = fetches.join_next() => {
                    if let Ok((market, trade)) = done {
                        venue.on_rest(market, trade, &mut actions);
                    }
                    Ok(())
                }
                market = resync.recv() => {
                    if let Ok(market) = market {
                        venue.on_mismatch(market, &mut actions);
                    } else if let Err(broadcast::error::RecvError::Closed) = market {
                        return "shutting down".into();
                    }
                    Ok(())
                }
                () = &mut retire_at, if *self.phase.borrow() != Phase::Retiring => {
                    self.phase.send_replace(Phase::Retiring);
                    Ok(())
                }
            };
            match result {
                Ok(()) => {}
                Err(VenueError::Rejected(why)) => {
                    metrics::counter!("messages_rejected_total", "exchange" => self.feed.id.clone()).increment(1);
                    if last_warning.is_none_or(|at| at.elapsed() > Duration::from_secs(10)) {
                        last_warning = Some(Instant::now());
                        tracing::warn!(exchange = self.feed.id, connection = %self.id, why, "message rejected");
                    }
                }
                Err(VenueError::Fatal(why)) => return why,
            }
        }
    }
}

/// Gets the latest trade, retrying until it succeeds. Dropped with the session.
async fn fetch(feed: Arc<Feed>, market: MarketIdx, delay: Duration) -> (MarketIdx, Trade) {
    sleep(delay).await;
    let mut backoff = Backoff::new(REST_BACKOFF_CAP);
    loop {
        match feed.rest.last_trade(feed.symbol(market)).await {
            Ok(trade) => return (market, trade),
            Err(error) => {
                tracing::warn!(exchange = feed.id, market, error = format!("{error:#}"), "REST baseline failed");
                sleep(backoff.next().max(Duration::from_millis(250))).await;
            }
        }
    }
}
