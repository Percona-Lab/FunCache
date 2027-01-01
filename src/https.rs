//! TLS for the ports that speak HTTP: `[admin.tls]` and `[health.tls]`.

use crate::mysql::tls::Acceptor;
use arc_swap::ArcSwapOption;
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncRead, AsyncWrite};
use tokio::net::TcpListener;
use tokio::sync::mpsc;

pub trait Stream: AsyncRead + AsyncWrite + Send + Unpin {}
impl<T: AsyncRead + AsyncWrite + Send + Unpin> Stream for T {}
type Io = Box<dyn Stream>;

/// What is used for the next connection. None = no TLS.
pub type Current = Arc<ArcSwapOption<Acceptor>>;

/// A port whose certificate can change.
pub struct Listener {
    ready: mpsc::Receiver<Io>,
}
impl Listener {
    pub fn new(l: TcpListener, tls: Current) -> Self {
        let (to, ready) = mpsc::channel::<Io>(64);
        tokio::spawn(async move {
            loop {
                let s = match l.accept().await {
                    Ok((s, _)) => s,
                    Err(e) => {
                        tracing::debug!("accept: {e}");
                        tokio::time::sleep(Duration::from_millis(50)).await;
                        continue;
                    }
                };
                let Some(a) = tls.load_full() else {
                    if to.send(Box::new(s)).await.is_err() {
                        return;
                    }
                    continue;
                };
                // Nobody has to wait for a client that says nothing.
                let to = to.clone();
                tokio::spawn(async move {
                    match tokio::time::timeout(Duration::from_secs(10), a.tls.accept(s)).await {
                        Ok(Ok(s)) => drop(to.send(Box::new(s)).await),
                        Ok(Err(e)) => tracing::debug!("TLS for HTTP: {e}"),
                        Err(_) => {}
                    }
                });
            }
        });
        Listener { ready }
    }
}
impl axum::serve::Listener for Listener {
    type Io = Io;
    type Addr = ();
    async fn accept(&mut self) -> (Io, ()) {
        match self.ready.recv().await {
            Some(s) => (s, ()),
            None => std::future::pending().await,
        }
    }
    fn local_addr(&self) -> std::io::Result<()> {
        Ok(())
    }
}
