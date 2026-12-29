//! State shared by all connections of one proxy process.

use crate::cache::fdb::{Fdb, Got};
use crate::cache::{Key, Local, Spec, Stored};
use crate::config::Config;
use crate::mysql::auth::Rsa;
use crate::mysql::backend::{Backend, Dedicated, Exec};
use crate::policy::{Change, Policy, Rules};
use crate::prefetch::Scheduler;
use crate::report::History;
use crate::stats::{Registry, add, inc, now_ms};
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::{Semaphore, mpsc, oneshot};

/// A refresh handed to an idle client session.
pub struct Job {
    pub spec: Arc<Spec>,
    pub reply: oneshot::Sender<Exec>,
}

/// How the prefetcher sees a client session.
pub struct Handle {
    /// ms since epoch when the session became idle outside a transaction; 0 = busy.
    pub idle_since: AtomicU64,
    pub jobs: mpsc::Sender<Job>,
}

pub struct App {
    pub cfg: Config,
    pub node: String,
    pub started: u64,
    pub policy: ArcSwap<Policy>,
    pub reg: Registry,
    pub history: Option<History>,
    pub local: Local,
    pub shared: Option<Arc<Shared>>,
    /// Holds rules and statistics; may be a different cluster than `shared`.
    pub state: Option<Arc<Fdb>>,
    pub backend: Backend,
    pub dedicated: Dedicated,
    pub sched: Scheduler,
    pub refresh_slots: Arc<Semaphore>,
    /// Sessions that can run refreshes, by session state.
    pub sessions: DashMap<u128, HashMap<u64, Arc<Handle>>>,
    /// Connection ids given to clients, and the matching ids on the server (for KILL).
    pub conn_ids: DashMap<u32, u32>,
    next_conn: AtomicU32,
    pub rsa: Rsa,
    pub tls: Option<tokio_rustls::TlsAcceptor>,
    change_lock: Mutex<()>,
}

/// Client connection ids start here, far above the ids a server hands out.
pub const FIRST_CONN_ID: u32 = 0x8000_0000;

impl App {
    pub fn new(cfg: Config) -> Result<Self> {
        let mut b = [0u8; 8];
        aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
        let node = u64::from_be_bytes(b);
        let open = |f: &str| Fdb::open(f, &cfg.fdb.prefix, node, cfg.fdb.timeout.0).map(Arc::new);
        let state = cfg.fdb.cluster_file.as_deref().map(open).transpose()?;
        let shared = match (&state, &cfg.fdb.cache_cluster_file) {
            (Some(_), Some(f)) if cfg.fdb.cache => Some(open(f)?),
            (Some(s), None) if cfg.fdb.cache => Some(s.clone()),
            _ => None,
        };
        let reg = Registry::new(cfg.stats.sample);
        Ok(App {
            node: format!("{node:016x}"),
            started: now_ms(),
            policy: Default::default(),
            local: Local::new(cfg.cache.local_size.0, cfg.cache.max_result.0, &reg.stripes),
            history: cfg.stats.history.then(Default::default),
            reg,
            shared: shared.map(|fdb| {
                Arc::new(Shared {
                    fdb,
                    down: AtomicBool::new(false),
                    full: AtomicBool::new(false),
                    bytes: AtomicU64::new(0),
                })
            }),
            state,
            backend: Backend::new(&cfg.backend, &cfg.pool)?,
            dedicated: Default::default(),
            sched: Default::default(),
            refresh_slots: Arc::new(Semaphore::new(cfg.prefetch.concurrency)),
            sessions: DashMap::new(),
            conn_ids: DashMap::new(),
            next_conn: AtomicU32::new(0),
            rsa: Rsa::generate()?,
            tls: crate::mysql::tls::acceptor(&cfg.tls)?,
            change_lock: Mutex::new(()),
            cfg,
        })
    }

    pub fn conn_id(&self) -> u32 {
        FIRST_CONN_ID | self.next_conn.fetch_add(1, Relaxed) & 0x7fff_ffff
    }

    pub fn set_policy(&self, mut p: Policy) {
        let old = self.policy.load();
        if p.rules != old.rules || p.flushes != old.flushes {
            p.generation = old.generation + 1;
            tracing::info!(
                "rules: {} users, {} tables, {} queries",
                p.rules.users.len(),
                p.rules.tables.len(),
                p.rules.queries.len()
            );
            self.policy.store(Arc::new(p));
        }
    }

    /// Rules at start: from FoundationDB, or from the file.
    pub async fn load_rules(&self) -> Result<()> {
        let from_file = || -> Result<Option<Rules>> {
            let Some(f) = self.cfg.policy.file.as_deref().filter(|f| std::path::Path::new(f).exists()) else {
                return Ok(None);
            };
            let r: Rules = toml::from_str(&std::fs::read_to_string(f)?).with_context(|| format!("reading {f}"))?;
            let (mut out, mut none) = (Rules::default(), Default::default());
            for c in r.changes() {
                c.check().with_context(|| format!("in {f}"))?.apply(&mut out, &mut none, 0);
            }
            Ok(Some(out))
        };
        let Some(s) = &self.state else {
            if let Some(rules) = from_file()? {
                self.set_policy(Policy { rules, ..Default::default() });
            }
            return Ok(());
        };
        let (mut rules, mut flushes, version, _) = s.load().await.context("reading rules from FoundationDB")?;
        if version == 0 {
            if let Some(r) = from_file()? {
                tracing::info!("importing rules from the policy file into FoundationDB");
                s.change(&r.changes().collect::<Vec<_>>()).await?;
                (rules, flushes, ..) = s.load().await?;
            }
        }
        self.set_policy(Policy { rules, flushes, generation: 0 });
        Ok(())
    }

    /// Change rules or flush. Takes effect here at once and on other proxies within moments.
    pub async fn change(&self, changes: Vec<Change>) -> Result<()> {
        let changes: Vec<Change> = changes.into_iter().map(Change::check).collect::<Result<_>>()?;
        if let Some(s) = &self.state {
            s.change(&changes).await?;
            let (rules, flushes, ..) = s.load().await?;
            self.set_policy(Policy { rules, flushes, generation: 0 });
            return Ok(());
        }
        let _one = self.change_lock.lock();
        let mut p = Policy::clone(&self.policy.load());
        let now = now_ms();
        changes.iter().for_each(|c| c.apply(&mut p.rules, &mut p.flushes, now));
        if let Some(f) = self.cfg.policy.file.as_ref().filter(|_| p.rules != self.policy.load().rules) {
            let tmp = format!("{f}.tmp");
            std::fs::write(&tmp, toml::to_string(&p.rules)?)
                .and_then(|_| std::fs::rename(&tmp, f))
                .with_context(|| format!("writing {f}"))?;
        }
        self.set_policy(p);
        Ok(())
    }

    /// Ask the shared tier. `wait_until` = how long to wait for another proxy that runs the query now.
    pub async fn acquire(
        self: &Arc<Self>,
        key: Key,
        newer_than: u64,
        ttl_ms: u64,
        wait_until: Option<Instant>,
    ) -> Acquired {
        let Some(s) = self.shared.as_ref() else { return Acquired::Run(None) };
        if ttl_ms < self.cfg.fdb.min_ttl.0 {
            inc(&self.reg.t().shared_short_ttl);
            return Acquired::Run(None);
        }
        loop {
            if s.down.load(Relaxed) {
                return Acquired::Run(None);
            }
            let start = self.cfg.stats.timing.then(Instant::now);
            let got = s.fdb.acquire(key, newer_than).await;
            let t = self.reg.t();
            if let Some(start) = start {
                if matches!(got, Ok(Got::Hit(_))) { &t.times.found } else { &t.times.missing }
                    .record(start.elapsed().as_micros() as u64);
            }
            match got {
                Ok(Got::Hit(e)) => {
                    inc(&t.shared_found);
                    return Acquired::Hit(e);
                }
                Ok(Got::Lease) => {
                    inc(&t.shared_missing);
                    return Acquired::Run(Some(Lease::new(self.clone(), s.clone(), key)));
                }
                Ok(Got::Wait(w)) => {
                    inc(&t.shared_busy);
                    let left = wait_until.map(|t| t.saturating_duration_since(Instant::now())).unwrap_or_default();
                    if left.is_zero() {
                        return Acquired::Busy;
                    }
                    let _ = tokio::time::timeout(left.min(Duration::from_secs(1)), w).await;
                }
                Err(e) => {
                    self.shared_failed(s, &e);
                    return Acquired::Run(None);
                }
            }
        }
    }

    fn shared_failed(&self, s: &Arc<Shared>, e: &anyhow::Error) {
        inc(&self.reg.t().shared_errors);
        if s.down.swap(true, Relaxed) {
            return;
        }
        tracing::warn!("shared cache unavailable, continuing with the local cache: {e:#}");
        // Check in the background, so that no client has to wait to find out that it is back.
        let s = s.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_millis(500)).await;
                if s.fdb.size().await.is_ok() {
                    break;
                }
            }
            s.down.store(false, Relaxed);
            tracing::info!("shared cache is back");
        });
    }
}

pub struct Shared {
    pub fdb: Arc<Fdb>,
    /// Set after an error, cleared by a background check.
    pub down: AtomicBool,
    pub full: AtomicBool,
    pub bytes: AtomicU64,
}

pub enum Acquired {
    Hit(Stored),
    /// Run the query. With a lease, other proxies wait for the result.
    Run(Option<Lease>),
    /// Another proxy is running it.
    Busy,
}

/// The right to produce one result for all proxies. Kept alive while the query runs.
pub struct Lease {
    app: Arc<App>,
    shared: Arc<Shared>,
    key: Key,
    renew: tokio::task::JoinHandle<()>,
    stored: bool,
}

impl Lease {
    fn new(app: Arc<App>, shared: Arc<Shared>, key: Key) -> Self {
        let s = shared.clone();
        let renew = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(1)).await;
                let _ = s.fdb.renew(key).await;
            }
        });
        Lease { app, shared, key, renew, stored: false }
    }
    /// Publish the result in the background.
    pub fn store(mut self, s: Stored) {
        if self.shared.full.load(Relaxed) {
            inc(&self.app.reg.t().shared_full);
            return;
        }
        self.stored = true;
        let (app, shared, key) = (self.app.clone(), self.shared.clone(), self.key);
        tokio::spawn(async move {
            match shared.fdb.put(key, &s).await {
                Ok(false) => {}
                Ok(true) => {
                    let t = app.reg.t();
                    inc(&t.shared_stored);
                    add(&t.shared_stored_bytes, s.wire.len() as u64);
                }
                Err(e) => {
                    app.shared_failed(&shared, &e);
                    let _ = shared.fdb.release(key).await;
                }
            }
        });
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        self.renew.abort();
        if !self.stored {
            let (s, key) = (self.shared.clone(), self.key);
            tokio::spawn(async move {
                let _ = s.fdb.release(key).await;
            });
        }
    }
}

/// Background work: follow rule changes, sweep the shared tier, publish statistics.
pub fn start_tasks(app: &Arc<App>) {
    let a = app.clone();
    tokio::spawn(crate::prefetch::run(a));
    let a = app.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            a.backend.expire_idle();
        }
    });
    if app.history.is_some() {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(60)).await;
                a.history.iter().for_each(|h| h.tick(&a.reg));
            }
        });
    }
    if let Some(s) = app.state.clone() {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                match s.load().await {
                    Ok((rules, flushes, _, changed)) => {
                        a.set_policy(Policy { rules, flushes, generation: 0 });
                        // The timeout covers a lost watch.
                        let _ = tokio::time::timeout(Duration::from_secs(10), changed).await;
                    }
                    Err(e) => {
                        tracing::warn!("cannot read rules, keeping the current ones: {e:#}");
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        let (a, s) = (app.clone(), app.state.clone().unwrap());
        tokio::spawn(async move {
            let mut last: HashMap<String, u64> = HashMap::new();
            loop {
                if let Err(e) = publish(&a, &s, &mut last).await {
                    tracing::debug!("publishing statistics: {e:#}");
                }
                tokio::time::sleep(Duration::from_secs(10)).await;
            }
        });
    }
    if let Some(s) = app.shared.clone() {
        let a = app.clone();
        tokio::spawn(async move {
            loop {
                if let Ok(n) = s.fdb.size().await {
                    s.bytes.store(n, Relaxed);
                    let full = n > a.cfg.fdb.max_size.0;
                    if full != s.full.swap(full, Relaxed) {
                        tracing::warn!(
                            "shared cache is {} ({n} bytes)",
                            if full { "full, storing nothing new" } else { "accepting results again" }
                        );
                    }
                }
                while matches!(s.fdb.sweep().await, Ok(500..)) {}
                // Spread the sweeps of several proxies.
                let jitter = u64::from_str_radix(&a.node[..4], 16).unwrap_or(0) % 2000;
                tokio::time::sleep(Duration::from_millis(4_000 + jitter)).await;
            }
        });
    }
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct NodeInfo {
    pub node: String,
    pub listen: String,
    pub cluster: String,
    pub started: u64,
    pub seen: u64,
}

/// Changes whenever a pattern has news.
fn seen(r: &crate::stats::Row) -> u64 {
    r.c.calls + r.c.refresh + r.c.refresh_used + r.c.refresh_unused
}

async fn publish(a: &App, s: &Fdb, last: &mut HashMap<String, u64>) -> Result<()> {
    let info = NodeInfo {
        node: a.node.clone(),
        listen: a.cfg.listen.clone(),
        cluster: a.cfg.cluster.clone(),
        started: a.started,
        seen: now_ms(),
    };
    let info = serde_json::to_vec(&info)?;
    let rows: Vec<_> = a.reg.digests.iter().map(|d| d.row()).filter(|r| last.get(&r.id) != Some(&seen(r))).collect();
    if rows.is_empty() {
        s.publish(&a.node, info.clone(), vec![]).await?;
    }
    for part in rows.chunks(300) {
        let kv = part.iter().map(|r| Ok((r.id.clone(), serde_json::to_vec(r)?))).collect::<Result<_>>()?;
        s.publish(&a.node, info.clone(), kv).await?;
        last.extend(part.iter().map(|r| (r.id.clone(), seen(r))));
    }
    for n in s.nodes().await? {
        if let Ok(n) = serde_json::from_slice::<NodeInfo>(&n) {
            if n.seen + 3_600_000 < now_ms() {
                s.forget_node(&n.node).await?;
            }
        }
    }
    Ok(())
}
