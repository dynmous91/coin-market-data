//! Protects the service from too many, too frequent or too slow clients.

use std::{
    collections::HashMap,
    io,
    net::{IpAddr, SocketAddr},
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll, ready},
    time::{Duration, Instant},
};

use axum::{
    extract::connect_info::Connected,
    serve::{IncomingStream, Listener},
};
use metrics::{counter, gauge};
use socket2::SockRef;
use tokio::{
    io::{AsyncRead, AsyncWrite, ReadBuf},
    net::{TcpListener, TcpStream},
    time::{Sleep, sleep},
};

#[derive(Debug, PartialEq, Eq)]
pub enum StreamRefusal {
    AtCapacity,
    TooManyFromAddress,
}

/// Counts open streams in total and per client address.
pub struct StreamLimits {
    total: usize,
    per_address: usize,
    open: Mutex<HashMap<IpAddr, usize>>,
}

/// One open stream; releases its place when dropped.
pub struct StreamPermit {
    limits: Arc<StreamLimits>,
    address: IpAddr,
}

impl StreamLimits {
    pub fn new(total: usize, per_address: usize) -> Arc<Self> {
        Arc::new(Self {
            total,
            per_address,
            open: Mutex::new(HashMap::new()),
        })
    }

    pub fn open(&self) -> usize {
        self.open
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .values()
            .sum()
    }

    pub fn admit(self: &Arc<Self>, address: IpAddr) -> Result<StreamPermit, StreamRefusal> {
        let mut open = self.open.lock().unwrap_or_else(|e| e.into_inner());
        let total: usize = open.values().sum();
        if total >= self.total {
            return Err(StreamRefusal::AtCapacity);
        }
        let mine = open.entry(address).or_default();
        if *mine >= self.per_address {
            return Err(StreamRefusal::TooManyFromAddress);
        }
        *mine += 1;
        gauge!("viewers_connected").set((total + 1) as f64);
        Ok(StreamPermit {
            limits: self.clone(),
            address,
        })
    }
}

impl Drop for StreamPermit {
    fn drop(&mut self) {
        let mut open = self.limits.open.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(count) = open.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                open.remove(&self.address);
            }
        }
        gauge!("viewers_connected").set(open.values().sum::<usize>() as f64);
    }
}

/// A token bucket per client address.
pub struct RateLimit {
    per_second: f64,
    burst: f64,
    buckets: Mutex<HashMap<IpAddr, (f64, Instant)>>,
}

const MAX_TRACKED_ADDRESSES: usize = 10_000;

impl RateLimit {
    pub fn new(per_second: f64, burst: f64) -> Self {
        Self {
            per_second,
            burst,
            buckets: Mutex::new(HashMap::new()),
        }
    }

    pub fn allow(&self, address: IpAddr, now: Instant) -> bool {
        let refill = |(tokens, at): (f64, Instant)| {
            (tokens + (now - at).as_secs_f64() * self.per_second).min(self.burst)
        };
        let mut buckets = self.buckets.lock().unwrap_or_else(|e| e.into_inner());
        if buckets.len() >= MAX_TRACKED_ADDRESSES {
            // A full bucket behaves exactly like an unknown address.
            buckets.retain(|_, bucket| refill(*bucket) < self.burst);
        }
        let bucket = buckets.entry(address).or_insert((self.burst, now));
        *bucket = (refill(*bucket), now);
        if bucket.0 < 1.0 {
            return false;
        }
        bucket.0 -= 1.0;
        true
    }
}

/// What the operating system may hold for one client. Left to itself it queues megabytes, and a
/// slow viewer would then read prices that are minutes old.
const SEND_BUFFER: usize = 16 * 1024;

/// Accepts connections that are closed when a client stops reading for too long.
pub struct SlowViewerListener {
    inner: TcpListener,
    timeout: Duration,
}

impl SlowViewerListener {
    pub fn new(inner: TcpListener, timeout: Duration) -> Self {
        Self { inner, timeout }
    }
}

impl Listener for SlowViewerListener {
    type Io = ImpatientStream;
    type Addr = SocketAddr;

    async fn accept(&mut self) -> (Self::Io, Self::Addr) {
        loop {
            match self.inner.accept().await {
                Ok((stream, address)) => {
                    // Updates are small and must not wait for more data.
                    let _ = stream.set_nodelay(true);
                    if let Err(error) = SockRef::from(&stream).set_send_buffer_size(SEND_BUFFER) {
                        tracing::warn!(event = "http.accept.unbounded", %error, "cannot limit a send buffer");
                    }
                    let stream = ImpatientStream {
                        stream,
                        timeout: self.timeout,
                        blocked: None,
                    };
                    return (stream, address);
                }
                Err(error) => {
                    // Usually too many open files; wait for some to close.
                    tracing::warn!(event = "http.accept.failed", %error, "cannot accept a connection");
                    sleep(Duration::from_millis(200)).await;
                }
            }
        }
    }

    fn local_addr(&self) -> io::Result<Self::Addr> {
        self.inner.local_addr()
    }
}

/// Address of the connecting client or proxy.
#[derive(Clone, Copy, Debug)]
pub struct Peer(pub SocketAddr);

impl Connected<IncomingStream<'_, SlowViewerListener>> for Peer {
    fn connect_info(stream: IncomingStream<'_, SlowViewerListener>) -> Self {
        Self(*stream.remote_addr())
    }
}

/// A TCP stream whose writes fail after being blocked for `timeout`.
pub struct ImpatientStream {
    stream: TcpStream,
    timeout: Duration,
    blocked: Option<Pin<Box<Sleep>>>,
}

impl ImpatientStream {
    fn guard<T>(
        &mut self,
        cx: &mut Context<'_>,
        result: Poll<io::Result<T>>,
    ) -> Poll<io::Result<T>> {
        if result.is_ready() {
            self.blocked = None;
            return result;
        }
        let timeout = self.timeout;
        let blocked = self.blocked.get_or_insert_with(|| Box::pin(sleep(timeout)));
        ready!(blocked.as_mut().poll(cx));
        counter!("slow_viewer_disconnects_total").increment(1);
        Poll::Ready(Err(io::ErrorKind::TimedOut.into()))
    }
}

impl AsyncRead for ImpatientStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for ImpatientStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write(cx, buf);
        self.guard(cx, result)
    }

    fn poll_write_vectored(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bufs: &[io::IoSlice<'_>],
    ) -> Poll<io::Result<usize>> {
        let result = Pin::new(&mut self.stream).poll_write_vectored(cx, bufs);
        self.guard(cx, result)
    }

    fn is_write_vectored(&self) -> bool {
        self.stream.is_write_vectored()
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const A: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 1));
    const B: IpAddr = IpAddr::V4(std::net::Ipv4Addr::new(10, 0, 0, 2));

    #[test]
    fn limits_streams_and_releases_them() {
        let limits = StreamLimits::new(2, 1);
        let first = limits.admit(A).ok().unwrap();
        assert_eq!(
            limits.admit(A).err(),
            Some(StreamRefusal::TooManyFromAddress)
        );
        let _second = limits.admit(B).ok().unwrap();
        assert_eq!(limits.admit(B).err(), Some(StreamRefusal::AtCapacity));
        drop(first);
        assert!(limits.admit(A).is_ok());
    }

    #[test]
    fn refills_request_allowance_over_time() {
        let limit = RateLimit::new(1.0, 2.0);
        let now = Instant::now();
        assert!(limit.allow(A, now) && limit.allow(A, now));
        assert!(!limit.allow(A, now));
        assert!(limit.allow(B, now));
        assert!(limit.allow(A, now + Duration::from_secs(1)));
    }
}
