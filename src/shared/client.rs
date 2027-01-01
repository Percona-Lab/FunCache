//! Connections of a proxy to a cache node. Many requests share them.

use super::Record;
use super::wire::{self, Answer, Ask, Frame, NodeStats, Reader};
use crate::cache::Key;
use crate::stats::now_ms;
use anyhow::{Context, Result, bail, ensure};
use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::Bytes;
use parking_lot::Mutex;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{CryptoProvider, aws_lc_rs::default_provider, verify_tls13_signature};
use rustls::pki_types::{CertificateDer, ServerName, UnixTime};
use rustls::{DigitallySignedStruct, SignatureScheme};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::net::TcpStream;
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

/// So that one large result does not hold up all others.
const CONNECTIONS: usize = 4;

pub struct Peer {
    pub record: Record,
    pub leaving: AtomicBool,
    link: Arc<Link>,
    tasks: Vec<AbortHandle>,
    pub stats: ArcSwap<NodeStats>,
}
impl Drop for Peer {
    fn drop(&mut self) {
        self.tasks.iter().for_each(|t| t.abort());
    }
}

struct Link {
    address: String,
    /// For messages.
    label: String,
    conns: [ArcSwapOption<Live>; CONNECTIONS],
    /// When it came back after it had been away, ms since epoch.
    back: AtomicU64,
    was_up: AtomicBool,
    away: AtomicBool,
    timeout: Patience,
}

/// How long to wait for a node. Can change.
#[derive(Clone)]
pub struct Patience(Arc<AtomicU64>);
impl Patience {
    pub fn new(t: Duration) -> Self {
        Patience(Arc::new(AtomicU64::new(t.as_millis() as u64)))
    }
    pub fn get(&self) -> Duration {
        Duration::from_millis(self.0.load(Relaxed))
    }
    pub fn set(&self, t: Duration) {
        self.0.store(t.as_millis() as u64, Relaxed);
    }
}

enum Slot {
    For(mpsc::Sender<(Answer, Bytes)>),
    /// Nobody waits any more. If the right to produce this result comes, it has to go back.
    Gone(Key),
}
type Pending = HashMap<u32, Slot>;

/// One connection.
struct Live {
    tx: mpsc::Sender<Frame>,
    /// None: the connection has ended.
    pending: Mutex<Option<Pending>>,
    next: AtomicU32,
    began: Instant,
    /// When something came the last time, in microseconds since `began`.
    heard: AtomicU64,
    /// A large result is being sent.
    large: AtomicBool,
}

/// A request without its final answer. The caller may give up at any time.
struct Waiting {
    live: Arc<Live>,
    id: u32,
    rx: mpsc::Receiver<(Answer, Bytes)>,
    /// It may bring the right to produce this result.
    lease: Option<Key>,
}
impl Drop for Waiting {
    fn drop(&mut self) {
        let mut p = self.live.pending.lock();
        let Some(p) = p.as_mut() else { return };
        let answered = p.remove(&self.id).is_none();
        let Some(key) = self.lease else { return };
        if !answered {
            p.insert(self.id, Slot::Gone(key));
        }
        // It came at the last moment. Nothing else can come now: the entry is locked.
        while let Ok((a, _)) = self.rx.try_recv() {
            if matches!(a, Answer::Lease) {
                self.live.give_back(key);
            }
        }
    }
}

pub struct Reply {
    pub answer: Answer,
    pub data: Bytes,
    /// Another proxy was producing the result.
    pub waited: bool,
}

impl Peer {
    pub(super) fn connect(record: Record, secret: [u8; 32], timeout: Patience) -> Arc<Self> {
        let link = Arc::new(Link {
            address: record.address.clone(),
            label: record.label(),
            conns: Default::default(),
            back: AtomicU64::new(0),
            was_up: AtomicBool::new(false),
            away: AtomicBool::new(false),
            timeout,
        });
        let provider = Arc::new(default_provider());
        let mut tls = rustls::ClientConfig::builder_with_provider(provider)
            .with_protocol_versions(&[&rustls::version::TLS13])
            .expect("TLS 1.3 is built in")
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Only(record.cert.clone(), default_provider())))
            .with_no_client_auth();
        tls.resumption = rustls::client::Resumption::disabled();
        let tls = tokio_rustls::TlsConnector::from(Arc::new(tls));
        let tasks = (0..CONNECTIONS)
            .map(|i| {
                let (link, tls) = (link.clone(), tls.clone());
                tokio::spawn(async move {
                    loop {
                        let e = link.run(i, &tls, secret).await;
                        link.conns[i].store(None);
                        link.changed(&e);
                        // Not all proxies at the same moment.
                        let ms = 100 + now_ms() % 100;
                        tokio::time::sleep(Duration::from_millis(ms)).await;
                    }
                })
                .abort_handle()
            })
            .collect();
        Arc::new(Peer { leaving: AtomicBool::new(record.leaving), record, link, tasks, stats: Default::default() })
    }

    pub fn up(&self) -> bool {
        self.link.up()
    }
    /// Since when it gets results: it has started then, or come back.
    pub fn since(&self) -> u64 {
        self.record.joined.max(self.link.back.load(Relaxed))
    }

    async fn ask(&self, key: Key, ask: &Ask, data: Bytes, wait: Duration) -> Result<Reply> {
        let i = key as usize % CONNECTIONS;
        let live = (0..CONNECTIONS).find_map(|n| self.link.conns[(i + n) % CONNECTIONS].load_full());
        let live = live.context("not connected")?;
        let (tx, rx) = mpsc::channel(2);
        let id = live.next.fetch_add(1, Relaxed);
        live.pending.lock().as_mut().context("connection lost")?.insert(id, Slot::For(tx));
        let lease = matches!(ask, Ask::Get { lease: true, .. }).then_some(key);
        let mut w = Waiting { live: live.clone(), id, rx, lease };
        let t = self.link.timeout.get();
        let sent = tokio::time::timeout(t, live.tx.send(wire::frame(id, ask, data))).await;
        ensure!(matches!(sent, Ok(Ok(()))), "cannot send");
        let (mut limit, mut waited, mut more) = (t, false, 10);
        loop {
            match tokio::time::timeout(limit, w.rx.recv()).await {
                Ok(Some((Answer::Wait, _))) => {
                    limit = t + wait;
                    waited = true;
                }
                Ok(Some((answer, data))) => {
                    w.lease = None;
                    return Ok(Reply { answer, data, waited });
                }
                Ok(None) => bail!("connection lost"),
                // Large results before this one may be on their way.
                Err(_) if !waited && more > 0 && live.silent_for() < t / 2 => {
                    more -= 1;
                    limit = t / 2;
                }
                Err(_) => bail!("no answer within {limit:?}"),
            }
        }
    }

    /// `not`: a version that is of no use. `lease`: become the one who produces the result, or wait this long for who does.
    pub async fn get(&self, key: Key, not: u64, lease: Option<Duration>) -> Result<Reply> {
        let wait = lease.unwrap_or_default();
        let ask = Ask::Get { key, lease: lease.is_some(), wait_ms: wait.as_millis().min(3_600_000) as u32, not };
        self.ask(key, &ask, Bytes::new(), wait).await
    }
    pub async fn put(&self, key: Key, group: &str, user: &str, times: (u64, u64), data: Bytes) -> Result<Answer> {
        let ask = Ask::Put { key, group: group.into(), user: user.into(), created: times.0, expires: times.1 };
        Ok(self.ask(key, &ask, data, Duration::ZERO).await?.answer)
    }
    /// There is no answer. If it does not arrive, the connection has ended, and the right with it.
    pub async fn release(&self, key: Key) {
        let i = key as usize % CONNECTIONS;
        // The right belongs to a connection, but which one it was is not known if some were away.
        for n in 0..CONNECTIONS {
            if let Some(l) = self.link.conns[(i + n) % CONNECTIONS].load_full() {
                let _ = l.tx.send(wire::frame(0, &Ask::Release { key }, Bytes::new())).await;
            }
        }
    }
    /// Also measures how long a lookup takes.
    pub async fn ask_stats(&self, group: &str) -> Result<NodeStats> {
        let a = self.ask(now_ms() as Key, &Ask::Stats { group: group.into() }, Bytes::new(), Duration::ZERO).await?;
        let Answer::Stats(s) = a.answer else { bail!("unexpected answer") };
        self.stats.store(Arc::new(s.clone()));
        Ok(s)
    }
}

impl Live {
    fn give_back(self: &Arc<Self>, key: Key) {
        let l = self.clone();
        tokio::spawn(async move { l.tx.send(wire::frame(0, &Ask::Release { key }, Bytes::new())).await });
    }
    fn silent_for(&self) -> Duration {
        Duration::from_micros(self.now().saturating_sub(self.heard.load(Relaxed)))
    }
    fn now(&self) -> u64 {
        self.began.elapsed().as_micros() as u64
    }
}

impl Link {
    fn up(&self) -> bool {
        self.conns.iter().any(|c| c.load().is_some())
    }
    /// Say so when it goes away or comes back.
    fn changed(&self, e: &anyhow::Error) {
        if self.up() {
            if self.away.swap(false, Relaxed) {
                self.back.store(now_ms(), Relaxed);
                tracing::info!(cache_node = self.label, "cache node {} is back", self.label);
            }
            self.was_up.store(true, Relaxed);
        } else if self.was_up.load(Relaxed) && !self.away.swap(true, Relaxed) {
            tracing::warn!(
                cache_node = self.label,
                "cache node {} does not answer, the others take over: {e:#}",
                self.label
            );
        } else {
            tracing::debug!("cache node {}: {e:#}", self.label);
        }
    }

    /// Connect, and work until the connection ends.
    async fn run(&self, i: usize, tls: &tokio_rustls::TlsConnector, secret: [u8; 32]) -> anyhow::Error {
        let open = async {
            let sock = TcpStream::connect(&self.address).await?;
            sock.set_nodelay(true)?;
            let tls = tls.connect(ServerName::try_from("funcache")?, sock).await?;
            let (mut r, mut w) = tokio::io::split(tls);
            let hello = wire::frame(0, &Ask::Hello { version: wire::VERSION, secret }, Bytes::new());
            tokio::io::AsyncWriteExt::write_all(&mut w, &hello.0).await?;
            tokio::io::AsyncWriteExt::flush(&mut w).await?;
            let mut reader = Reader::default();
            let first = reader.next(&mut r, || ()).await?;
            let (_, head, _) = first.context("refused: see the log of the node, or another version of FunCache")?;
            ensure!(matches!(postcard::from_bytes(&head)?, Answer::Welcome), "unexpected answer");
            anyhow::Ok((reader, r, w))
        };
        let (mut reader, mut r, w) = match tokio::time::timeout(Duration::from_secs(2), open).await {
            Ok(Ok(x)) => x,
            Ok(Err(e)) => return e,
            Err(_) => return anyhow::anyhow!("cannot connect"),
        };
        let (tx, rx) = mpsc::channel(256);
        let live = Arc::new(Live {
            tx,
            pending: Mutex::new(Some(HashMap::new())),
            next: AtomicU32::new(1),
            began: Instant::now(),
            heard: AtomicU64::new(0),
            large: AtomicBool::new(false),
        });
        self.conns[i].store(Some(live.clone()));
        self.changed(&anyhow::anyhow!(""));
        let read = async {
            loop {
                let next = reader.next(&mut r, || live.heard.store(live.now(), Relaxed)).await;
                let (id, head, data) = match next {
                    Ok(Some(f)) => f,
                    Ok(None) => return anyhow::anyhow!("connection closed"),
                    Err(e) => return e,
                };
                let answer: Answer = match postcard::from_bytes(&head) {
                    Ok(a) => a,
                    Err(e) => return e.into(),
                };
                let mut pending = live.pending.lock();
                let Some(p) = pending.as_mut() else { continue };
                if matches!(answer, Answer::Wait) {
                    if let Some(Slot::For(to)) = p.get(&id) {
                        let _ = to.try_send((answer, data));
                    }
                    continue;
                }
                match p.remove(&id) {
                    Some(Slot::For(to)) => drop(to.try_send((answer, data))),
                    Some(Slot::Gone(key)) if matches!(answer, Answer::Lease) => live.give_back(key),
                    _ => {}
                }
            }
        };
        // Something is always on its way, so that silence means that the node is gone.
        let check = async {
            let every = (self.timeout.get() / 2).max(Duration::from_millis(50)).min(super::QUIET / 6);
            let ping = Ask::Stats { group: String::new() };
            loop {
                let asked = live.now();
                if live.tx.send(wire::frame(0, &ping, Bytes::new())).await.is_err() {
                    std::future::pending::<()>().await;
                }
                let silent = || live.heard.load(Relaxed) < asked;
                tokio::time::sleep(every).await;
                if silent() {
                    tokio::time::sleep(self.timeout.get().saturating_sub(every)).await;
                }
                // It cannot answer before it has all of a large result.
                while silent() && live.large.load(Relaxed) && live.silent_for() < super::QUIET {
                    tokio::time::sleep(every).await;
                }
                if silent() {
                    return anyhow::anyhow!("nothing heard for {:?}", live.silent_for());
                }
            }
        };
        let e = tokio::select! {
            e = read => e,
            e = check => e,
            r = wire::write(w, rx, &live.large) => r.err().unwrap_or_else(|| anyhow::anyhow!("connection closed")),
        };
        // First, so that nobody sends to it any more. Then all who wait find out.
        self.conns[i].store(None);
        live.pending.lock().take();
        e
    }
}

/// Accepts the certificate from the list and no other.
#[derive(Debug)]
struct Only(Vec<u8>, CryptoProvider);
impl ServerCertVerifier for Only {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer<'_>,
        _: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        if cert.as_ref() == &self.0[..] {
            return Ok(ServerCertVerified::assertion());
        }
        Err(rustls::Error::General("not the certificate in the list of cache nodes".into()))
    }
    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.3 only".into()))
    }
    fn verify_tls13_signature(
        &self,
        m: &[u8],
        c: &CertificateDer<'_>,
        d: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(m, c, d, &self.1.signature_verification_algorithms)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.1.signature_verification_algorithms.supported_schemes()
    }
}
