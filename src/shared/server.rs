//! A cache node: keeps results in memory for the proxies. It is in the list in FoundationDB as long as it runs.

use super::store::{Got, Item, Store, Woken};
use super::wire::{self, Answer, Ask, Frame, Reader};
use super::{Cluster, LAG_MS, Peer, QUIET, Record};
use crate::cache::Key;
use crate::cache::fdb::Fdb;
use crate::config::Config;
use crate::health::{Health, Patience};
use crate::stats::now_ms;
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use futures_util::StreamExt;
use parking_lot::Mutex;
use rustls::pki_types::PrivateKeyDer;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::mpsc;
use tokio::task::AbortHandle;

/// What a node needs once it is in the list.
struct Joined {
    state: Arc<Fdb>,
    record: Record,
    beat: AbortHandle,
    mover: Arc<Mover>,
    moving: AbortHandle,
}

/// What others want to know of the node of this process.
pub struct Me {
    pub store: Arc<Store>,
    pub record: Record,
}

pub struct Node {
    pub me: Arc<Me>,
    leave_time: Duration,
    joined: Arc<Mutex<Option<Joined>>>,
    joining: AbortHandle,
}

/// What does not change while the node tries to join.
struct Plan {
    listener: TcpListener,
    tls: tokio_rustls::TlsAcceptor,
    record: Record,
    store: Arc<Store>,
    ready_wait: Duration,
}

/// Start the node of this process, if one is configured. It joins the others as soon as FoundationDB answers.
pub async fn start(cfg: &Config, state: &Arc<Fdb>, health: &Arc<Health>) -> Result<Option<Node>> {
    let Some(listen) = &cfg.node.listen else { return Ok(None) };
    let store = Arc::new(Store::new(cfg.node.size.0, cfg.cache.max_result.0));
    let listener = TcpListener::bind(listen).await.with_context(|| format!("node.listen {listen}"))?;
    let address = match &cfg.node.address {
        Some(a) => a.clone(),
        None => listener.local_addr()?.to_string(),
    };
    let k = rcgen::generate_simple_self_signed(vec!["funcache".to_string()])?;
    let cert = k.cert.der().to_vec();
    let key = PrivateKeyDer::try_from(k.key_pair.serialize_der()).map_err(anyhow::Error::msg)?;
    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let mut tls = rustls::ServerConfig::builder_with_provider(provider)
        .with_protocol_versions(&[&rustls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(vec![k.cert.der().clone()], key)?;
    // Connections last, so nobody comes back with a ticket.
    tls.send_tls13_tickets = 0;
    let tls = tokio_rustls::TlsAcceptor::from(Arc::new(tls));
    let s = store.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            // May take a while if very many expire together.
            let s = s.clone();
            let _ = tokio::task::spawn_blocking(move || s.sweep()).await;
        }
    });
    let name = cfg.node.name.clone().filter(|n| *n != address).unwrap_or_default();
    let record = Record {
        name,
        address,
        size: cfg.node.size.0,
        joined: now_ms(),
        seen: now_ms(),
        leaving: false,
        cert,
        wire: super::wire::VERSION,
    };
    let me = Arc::new(Me { store: store.clone(), record: record.clone() });
    let plan = Plan { listener, tls, record, store, ready_wait: cfg.node.ready_wait.get() };
    let joined = Arc::new(Mutex::new(None));
    let (state, health, place) = (state.clone(), health.clone(), joined.clone());
    let joining = tokio::spawn(async move {
        let limit = plan.ready_wait;
        let j = join(plan, &state).await;
        let mover = j.mover.clone();
        *place.lock() = Some(j);
        health.next("joining", "refilling");
        mover.refilled(limit).await;
        health.done("refilling");
    });
    Ok(Some(Node { me, leave_time: cfg.node.leave_time.get(), joined, joining: joining.abort_handle() }))
}

async fn join(plan: Plan, state: &Arc<Fdb>) -> Joined {
    let Plan { listener: l, tls, mut record, store, .. } = plan;
    let mut p = Patience::default();
    let secret = loop {
        match state.node_secret().await {
            Ok(s) => break s,
            Err(e) => p.wait("cache node: cannot join, FoundationDB does not answer", &e).await,
        }
    };
    let s = store.clone();
    tokio::spawn(async move {
        let ids = AtomicU64::new(1);
        loop {
            let (sock, from) = match l.accept().await {
                Ok(x) => x,
                Err(e) => {
                    tracing::warn!("cache node: {e}");
                    tokio::time::sleep(Duration::from_millis(100)).await;
                    continue;
                }
            };
            let (tls, s, id) = (tls.clone(), s.clone(), ids.fetch_add(1, Relaxed));
            tokio::spawn(async move {
                s.meters.connected.fetch_add(1, Relaxed);
                let r = serve(sock, tls, &s, id, secret).await;
                s.meters.connected.fetch_sub(1, Relaxed);
                s.release_all(id);
                if let Err(e) = r {
                    tracing::debug!("cache node: connection from {from}: {e:#}");
                }
            });
        }
    });
    loop {
        match state.join_list(&mut record).await {
            Ok(()) => break,
            Err(e) => p.wait("cache node: cannot join the list", &e).await,
        }
    }
    let version = crate::version::FULL;
    tracing::info!(
        cache_node = record.label(),
        "cache node {}: FunCache {version}, {} MB for results",
        record.label(),
        record.size >> 20
    );
    store.meters.state_answers.store(1, Relaxed);
    let (s, mut r, meters) = (state.clone(), record.clone(), store.clone());
    let beat = tokio::spawn(async move {
        let mut replaced = false;
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            r.seen = now_ms();
            let here = s.set_node(&r, false).await;
            meters.meters.state_answers.store(here.is_ok() as u64, Relaxed);
            match here {
                Ok(here) if here == replaced => {
                    replaced = !here;
                    if replaced {
                        let n = r.label();
                        tracing::warn!(
                            cache_node = n,
                            "cache node {n}: another process has this name now and takes the place of this one"
                        );
                    }
                }
                Ok(_) => {}
                Err(e) => tracing::debug!("cache node: {e:#}"),
            }
        }
    });
    // Large results of many at once take longer than an answer normally does.
    let others = Cluster::new(state.clone(), Duration::from_secs(2));
    others.start().await;
    let mover = Arc::new(Mover { me: record.clone(), store, others });
    let moving = tokio::spawn(mover.clone().run()).abort_handle();
    Joined { state: state.clone(), record, beat: beat.abort_handle(), mover, moving }
}

/// Hands over results that belong to other nodes, because one has come, or this one is leaving.
struct Mover {
    me: Record,
    store: Arc<Store>,
    others: Arc<Cluster>,
}

impl Mover {
    async fn run(self: Arc<Self>) {
        let mut last = vec![];
        loop {
            // Before looking: what changes meanwhile is found the next time.
            let (at, now) = (now_ms(), self.others.present());
            if now != last {
                let moved = self.settle().await;
                last = now;
                // Until all proxies ask the new node.
                tokio::time::sleep(Duration::from_secs(2)).await;
                self.store.forget(&moved);
            }
            self.store.settled.store(at, Relaxed);
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    }

    /// Until the others have handed over what belongs here. Then the next one can be stopped and nothing is lost.
    async fn refilled(&self, limit: Duration) {
        let (start, mut ticks) = (Instant::now(), tokio::time::interval(Duration::from_millis(250)));
        loop {
            ticks.tick().await;
            let all = self.others.all();
            let other = |p: &&Arc<Peer>| p.record.name() != self.me.name() && !p.leaving.load(Relaxed);
            let asked = all.iter().filter(other).map(async |p| match p.ask_stats("").await {
                Ok(s) => s.entries == 0 || s.settled >= self.me.joined + LAG_MS,
                // One that is lost has nothing to give, but it may only need a moment.
                Err(_) => !p.up() && start.elapsed() > QUIET,
            });
            if futures_util::future::join_all(asked).await.into_iter().all(|done| done) {
                break;
            }
            if start.elapsed() > limit {
                tracing::warn!("cache node: after {limit:?}, the others still have results that belong here");
                break;
            }
        }
        tracing::info!("cache node: ready after {:.1} s", start.elapsed().as_secs_f64());
    }

    /// Returns what has another place now, with its version.
    async fn settle(self: &Arc<Self>) -> Vec<(Key, u64)> {
        let (mut version, mut quiet, mut moved) = (0, 0, vec![]);
        let (mut again, mut tries) = (vec![], 0);
        // Some proxies learn a moment later that the nodes have changed.
        while quiet < 3 {
            let me = self.clone();
            let failed: Vec<Arc<Item>> = std::mem::take(&mut again);
            let look = move || {
                let mut newest = version;
                let mut away = vec![];
                for i in failed.into_iter().chain(me.store.since(version)) {
                    newest = newest.max(i.version);
                    if let Some(r) = me.others.route(i.key, 0).filter(|r| !r.owner.record.is(&me.me)) {
                        away.push((i, r.owner));
                    }
                }
                // First what saves the database most for its size, in case the time is not enough for all.
                away.sort_by_cached_key(|(i, _)| std::cmp::Reverse(i.worth()));
                (newest, away)
            };
            let Ok((newest, away)) = tokio::task::spawn_blocking(look).await else { return moved };
            quiet = if away.is_empty() { quiet + 1 } else { 0 };
            version = newest;
            let (all, before, meters) = (away.len(), moved.len(), &self.store.meters);
            meters.to_hand_over.store(all as u64, Relaxed);
            let put = async |(i, to): (Arc<Item>, Arc<Peer>)| {
                // It may leave as well meanwhile. Then the result has yet another place.
                let here = !to.leaving.load(Relaxed);
                let times = (i.created, i.expires);
                if here && to.put(i.key, &i.owner.group, &i.owner.user, times, i.data.clone()).await.is_ok() {
                    meters.to_hand_over.fetch_sub(1, Relaxed);
                    meters.handed_over.fetch_add(1, Relaxed);
                    return Ok((i.key, i.version));
                }
                Err(i)
            };
            let mut puts = futures_util::stream::iter(away).map(put).buffer_unordered(64);
            while let Some(r) = puts.next().await {
                match r {
                    Ok(m) => moved.push(m),
                    Err(i) => again.push(i),
                }
            }
            drop(puts);
            if all > 0 {
                tracing::info!("cache node: {} of {all} results handed over to other nodes", moved.len() - before);
            }
            if !again.is_empty() {
                tries += 1;
                if tries > 20 {
                    again.clear();
                }
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        moved
    }
}

impl Node {
    /// Take no new results, hand over what is here to the nodes that stay, and answer until that is done.
    pub async fn leave(self) {
        self.joining.abort();
        let Some(j) = self.joined.lock().take() else { return };
        j.leave(self.leave_time).await;
    }
}

impl Joined {
    async fn leave(mut self, time: Duration) {
        self.beat.abort();
        let label = self.record.label();
        self.mover.store.meters.leaving.store(1, Relaxed);
        self.record.leaving = true;
        self.record.seen = now_ms();
        let listed = match self.state.set_node(&self.record, true).await {
            Ok(x) => x,
            Err(e) => return tracing::warn!("cache node: cannot say that it is leaving: {e:#}"),
        };
        tracing::info!(cache_node = label, "cache node {label}: leaving");
        self.moving.abort();
        let (start, meters) = (Instant::now(), &self.mover.store.meters);
        let before = meters.handed_over.load(Relaxed);
        let all = async {
            // It has to know that it is leaving.
            let others = &self.mover.others;
            let me = |p: &Arc<Peer>| p.record.is(&self.record) && !p.leaving.load(Relaxed);
            while listed && others.all().iter().any(me) {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
            self.mover.settle().await
        };
        let in_time = tokio::time::timeout(time, all).await.is_ok();
        let n = meters.handed_over.load(Relaxed) - before;
        let (left, s) = (meters.to_hand_over.load(Relaxed), start.elapsed().as_secs_f64());
        if self.mover.others.present().is_empty() {
            tracing::info!(
                cache_node = label,
                "cache node {label}: no other node stays, {n} results handed over before"
            );
        } else if in_time && left == 0 {
            tracing::info!(cache_node = label, "cache node {label}: all {n} results handed over in {s:.1} s");
        } else {
            tracing::warn!(
                cache_node = label,
                "cache node {label}: {n} results handed over in {s:.1} s, {left} lost (node.leave_time = {time:?})"
            );
        }
        let _ = self.state.remove_node(&self.record).await;
        // Until the proxies have seen that.
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

async fn serve(
    sock: TcpStream,
    tls: tokio_rustls::TlsAcceptor,
    store: &Arc<Store>,
    id: u64,
    secret: [u8; 32],
) -> Result<()> {
    sock.set_nodelay(true)?;
    let limit = Duration::from_secs(5);
    let tls = tokio::time::timeout(limit, tls.accept(sock)).await.context("no TLS handshake")??;
    let (mut r, w) = tokio::io::split(tls);
    let mut reader = Reader::default();
    let hello = tokio::time::timeout(limit, reader.next(&mut r, || ())).await.context("no greeting")??;
    let Some((n, head, _)) = hello else { return Ok(()) };
    match postcard::from_bytes(&head) {
        Ok(Ask::Hello { version, secret: s }) => {
            ensure!(aws_lc_rs::constant_time::verify_slices_are_equal(&s, &secret).is_ok(), "wrong secret");
            ensure!(version == wire::VERSION, "another version of FunCache");
        }
        _ => bail!("no greeting"),
    }
    let (tx, rx) = mpsc::channel::<Frame>(256);
    tx.send(wire::frame(n, &Answer::Welcome, Bytes::new())).await?;
    let large = Default::default();
    let read = async {
        loop {
            // Proxies say something all the time. One that does not has stopped, and others can do what it was going to.
            let next = tokio::time::timeout(QUIET, reader.next(&mut r, || ())).await.context("nothing heard")??;
            let Some((n, head, tail)) = next else { return Ok(()) };
            handle(store, id, n, postcard::from_bytes(&head)?, tail, &tx).await?;
        }
    };
    tokio::select! {
        r = read => r,
        r = wire::write(w, rx, &large) => r,
    }
}

fn answer(n: u32, g: Got) -> Frame {
    match g {
        Got::Hit(i) => wire::frame(n, &Answer::Hit { version: i.version }, i.data.clone()),
        Got::Lease => wire::frame(n, &Answer::Lease, Bytes::new()),
        Got::Missing => wire::frame(n, &Answer::Missing, Bytes::new()),
        Got::Wait(_) => wire::frame(n, &Answer::Wait, Bytes::new()),
    }
}

async fn handle(store: &Arc<Store>, by: u64, n: u32, ask: Ask, tail: Bytes, tx: &mpsc::Sender<Frame>) -> Result<()> {
    let say = |a: Answer| wire::frame(n, &a, Bytes::new());
    let f = match ask {
        Ask::Hello { .. } => bail!("greeted twice"),
        Ask::Get { key, lease, wait_ms, not } => {
            let got = store.get(key, not, lease.then_some(by));
            if let Got::Wait(rx) = got {
                if wait_ms == 0 {
                    say(Answer::Busy)
                } else {
                    tx.send(say(Answer::Wait)).await?;
                    tokio::spawn(wait(store.clone(), by, n, (key, not), wait_ms, rx, tx.clone()));
                    return Ok(());
                }
            } else {
                answer(n, got)
            }
        }
        Ask::Put { key, group, user, created, expires } => {
            // The buffer it came in may be much larger.
            say(store.put(key, &group, &user, created, expires, crate::cache::exact(&tail)))
        }
        Ask::Release { key } => {
            store.release(key, by);
            return Ok(());
        }
        Ask::Stats { group } => say(Answer::Stats(store.stats(&group))),
    };
    tx.send(f).await.context("connection closed")
}

async fn wait(
    store: Arc<Store>,
    by: u64,
    n: u32,
    (key, not): (u128, u64),
    ms: u32,
    rx: tokio::sync::oneshot::Receiver<Woken>,
    tx: mpsc::Sender<Frame>,
) {
    let end = tokio::time::Instant::now() + Duration::from_millis(ms as u64);
    let mut got = Got::Wait(rx);
    while let Got::Wait(rx) = got {
        got = match tokio::time::timeout_at(end, rx).await {
            Ok(Ok(Woken::Result(i))) if i.version != not => Got::Hit(i),
            Ok(_) => store.get(key, not, Some(by)),
            Err(_) => {
                let _ = tx.send(wire::frame(n, &Answer::Busy, Bytes::new())).await;
                return;
            }
        };
    }
    let leased = matches!(got, Got::Lease);
    // The connection may have ended meanwhile, and with it all its rights.
    if tx.send(answer(n, got)).await.is_err() && leased {
        store.release(key, by);
    }
}
