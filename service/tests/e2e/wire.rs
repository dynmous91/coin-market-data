//! A network path that can be frozen or cut, to fail the way real networks do.

use std::{net::SocketAddr, sync::Arc};

use serde::Deserialize;
use tokio::{
    io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    sync::watch,
};

#[derive(Clone, Copy, Debug, Deserialize, PartialEq)]
#[serde(rename_all = "lowercase")]
pub enum Network {
    Open,
    /// Connections stay open, but nothing passes.
    Frozen,
    /// Connections are closed and new ones fail.
    Cut,
}

type State = (Network, Option<SocketAddr>);

pub struct Wire {
    pub address: SocketAddr,
    state: Arc<watch::Sender<State>>,
}

impl Wire {
    pub async fn listen(address: SocketAddr) -> Self {
        let listener = TcpListener::bind(address)
            .await
            .unwrap_or_else(|e| panic!("cannot listen on {address}: {e}"));
        let address = listener.local_addr().unwrap();
        let state = Arc::new(watch::Sender::new((Network::Open, None)));
        let shared = state.clone();
        tokio::spawn(async move {
            loop {
                if let Ok((client, _)) = listener.accept().await {
                    tokio::spawn(carry(client, shared.subscribe()));
                }
            }
        });
        Self { address, state }
    }

    /// Connections to the previous target are closed.
    pub fn lead_to(&self, target: SocketAddr) {
        self.state.send_replace((Network::Open, Some(target)));
    }

    pub fn set(&self, network: Network) {
        self.state.send_modify(|state| state.0 = network);
    }
}

async fn carry(client: TcpStream, mut state: watch::Receiver<State>) {
    let Ok(now) = state.wait_for(|s| s.0 != Network::Frozen).await.map(|s| *s) else {
        return;
    };
    let (Network::Open, Some(target)) = now else {
        return;
    };
    let Ok(server) = TcpStream::connect(target).await else {
        return;
    };
    let _ = (client.set_nodelay(true), server.set_nodelay(true));
    let (from_client, to_client) = client.into_split();
    let (from_server, to_server) = server.into_split();
    let mut broken = state.clone();
    tokio::select! {
        () = pump(from_client, to_server, state.clone()) => {}
        () = pump(from_server, to_client, state) => {}
        _ = broken.wait_for(|s| s.0 == Network::Cut || s.1 != Some(target)) => {}
    }
}

async fn pump(
    mut from: impl AsyncRead + Unpin,
    mut to: impl AsyncWrite + Unpin,
    mut state: watch::Receiver<State>,
) {
    let mut buffer = vec![0; 16 * 1024];
    while let Ok(n @ 1..) = from.read(&mut buffer).await {
        if state.wait_for(|s| s.0 != Network::Frozen).await.is_err()
            || to.write_all(&buffer[..n]).await.is_err()
        {
            return;
        }
    }
}
