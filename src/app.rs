//! State shared by all connections of one proxy process.

use crate::cache::fdb::{Fdb, Got, Look};
use crate::cache::{Entry, Key, Local, Spec, Stored};
use crate::config::Config;
use crate::config::Quota;
use crate::dbload::DbLimits;
use crate::invalidate::Changes;
use crate::limiter::{Limiter, Rate, Work};
use crate::mysql::auth::Rsa;
use crate::mysql::backend::{Backend, Dedicated, Exec};
use crate::mysql::tls::{Acceptor, acceptor};
use crate::policy::{Change, Policy, Rules};
use crate::prefetch::Scheduler;
use crate::report::History;
use crate::sharing::{self, Costs, Lock};
use crate::stats::{Digest, Registry, add, inc, now_ms};
use crate::tenants::{Refused, Seat, Tenant, Tenants};
use crate::topology::Server;
use crate::usage::{Ledger, Used, hour};
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, oneshot};

/// A refresh handed to an idle client session.
pub struct Job {
    pub spec: Arc<Spec>,
    pub reply: oneshot::Sender<Exec>,
}

/// For a client session, handled when it is idle.
pub enum Msg {
    Refresh(Job),
    /// Its server is no longer the right one.
    Leave,
}

/// A client session, for KILL and for changes of the servers.
pub struct Open {
    /// Connection id on the server.
    pub id: u32,
    pub server: Arc<Server>,
    pub user: Mutex<String>,
    /// Connected to read from replicas.
    pub reads: bool,
    pub to: mpsc::Sender<Msg>,
    /// ms since epoch; 0 = the session is on the right server.
    pub wrong_since: AtomicU64,
    /// `Leave` was sent.
    pub told: AtomicBool,
    /// End the session, whatever it is doing.
    pub cut: Arc<Notify>,
}

/// How the prefetcher sees a client session.
pub struct Handle {
    /// ms since epoch when the session became idle outside a transaction; 0 = busy.
    pub idle_since: AtomicU64,
    pub jobs: mpsc::Sender<Msg>,
}

/// What all server groups in this process share.
pub struct Common {
    pub node: String,
    pub started: u64,
    pub cfg: Config,
    state: Option<Fdb>,
    shared: Option<Fdb>,
    /// For groups without a part of their own.
    local: Arc<Local>,
    /// The parts of cache.local_size that groups have for themselves.
    parts: Mutex<HashMap<String, u64>>,
    /// In the shared tier, all groups together.
    shared_bytes: AtomicU64,
    pub rsa: Rsa,
    pub tls: Option<Acceptor>,
    /// The same for PostgreSQL.
    pub pg_tls: Option<Acceptor>,
    /// For requests to cancel a query of PostgreSQL: which server has given out this key.
    pub cancel: DashMap<Bytes, (Arc<App>, Arc<Server>)>,
    /// Client connections of all groups.
    pub open: AtomicU64,
    next_conn: AtomicU32,
}

impl Common {
    #[cfg_attr(not(feature = "fdb"), allow(unreachable_code))]
    pub fn new(cfg: Config) -> Result<Self> {
        let mut b = [0u8; 8];
        aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
        let node = u64::from_be_bytes(b);
        let open = |f: &str| Fdb::open(f, &cfg.fdb.prefix, node, cfg.fdb.timeout.0, cfg.fdb.read_age.get());
        let state = cfg.fdb.cluster_file.as_deref().map(open).transpose()?;
        let shared = match (&state, &cfg.fdb.cache_cluster_file) {
            (Some(_), Some(f)) if cfg.fdb.cache => Some(open(f)?),
            (Some(s), None) if cfg.fdb.cache => Some(s.group("")),
            _ => None,
        };
        Ok(Common {
            node: format!("{node:016x}"),
            started: now_ms(),
            state,
            shared,
            local: Arc::new(Local::new(cfg.cache.local_size.0, cfg.cache.max_result.0)),
            parts: Default::default(),
            shared_bytes: AtomicU64::new(0),
            rsa: Rsa::generate()?,
            tls: acceptor(&cfg.tls, None)?,
            pg_tls: acceptor(&cfg.tls, Some("postgresql"))?,
            cancel: DashMap::new(),
            open: AtomicU64::new(0),
            next_conn: AtomicU32::new(0),
            cfg,
        })
    }

    /// Give a group a part of local memory for itself, or none. What is left is for the others.
    fn set_part(&self, group: &str, size: Option<u64>) {
        let mut parts = self.parts.lock();
        match size {
            Some(s) => parts.insert(group.into(), s),
            None => parts.remove(group),
        };
        let rest = self.cfg.cache.local_size.0.saturating_sub(parts.values().sum()).max(1 << 20);
        self.local.resize(rest);
    }
    /// Is that possible?
    fn check_part(&self, group: &str, size: u64) -> Result<()> {
        let others: u64 = self.parts.lock().iter().filter(|p| p.0 != group).map(|p| p.1).sum();
        let free = self.cfg.cache.local_size.0.saturating_sub(others + (1 << 20));
        anyhow::ensure!(size <= free, "local_size: cache.local_size has room for {} MB", free >> 20);
        Ok(())
    }

    pub fn conn_id(&self) -> u32 {
        FIRST_CONN_ID | self.next_conn.fetch_add(1, Relaxed) & 0x7fff_ffff
    }
}

/// One server group.
pub struct App {
    pub common: Arc<Common>,
    pub cfg: Config,
    pub node: String,
    pub started: u64,
    pub policy: ArcSwap<Policy>,
    /// What happens to the tables in the database.
    pub changes: Changes,
    pub reg: Registry,
    pub tenants: Tenants,
    /// Of the whole group.
    pub limit: Arc<Limiter>,
    pub db: Arc<DbLimits>,
    /// Connections of the group to other proxies.
    pub elsewhere: AtomicU64,
    pub ledger: Ledger,
    pub history: Option<History>,
    local: ArcSwap<Local>,
    /// As it applies now.
    pub quota: ArcSwap<Quota>,
    pub shared: Option<Arc<Shared>>,
    /// Holds rules and statistics; may be a different cluster than `shared`.
    pub state: Option<Arc<Fdb>>,
    pub backend: Arc<Backend>,
    pub dedicated: Dedicated,
    /// The same for PostgreSQL: connections of the prefetch account, and the state each was left in.
    pub pg_dedicated: Mutex<Vec<(crate::pgsql::auth::Own, u128)>>,
    /// What functions of PostgreSQL do.
    pub functions: Arc<crate::pgsql::names::Functions>,
    pub sched: Scheduler,
    pub refreshes: crate::prefetch::Queue,
    /// Sessions that can run refreshes, by session state.
    pub sessions: DashMap<u128, HashMap<u64, Arc<Handle>>>,
    /// By the connection ids given to clients.
    pub conn_ids: DashMap<u32, Open>,
    change_lock: Mutex<()>,
}

/// A server that has not answered for this long, and has been replaced, will not answer its sessions either.
const GONE_MS: u64 = 5_000;
/// Sessions stay this long on a replica that is not good enough any more.
const READS_GRACE_MS: u64 = 2_000;

/// Client connection ids start here, far above the ids a server hands out.
pub const FIRST_CONN_ID: u32 = 0x8000_0000;

impl App {
    pub fn new(common: &Arc<Common>, cfg: Config) -> Result<Self> {
        let state = common.state.as_ref().map(|s| Arc::new(s.group(&cfg.cluster)));
        let shared = common.shared.as_ref().map(|s| Arc::new(s.group(&cfg.cluster)));
        let reg = Registry::new(cfg.stats.sample);
        let quota = cfg.quota.clone();
        let app = App {
            common: common.clone(),
            node: common.node.clone(),
            started: common.started,
            policy: Default::default(),
            changes: Changes::new(&cfg, reg.stripes.clone()),
            local: ArcSwap::new(common.local.clone()),
            quota: Default::default(),
            tenants: Tenants::new(&cfg, state.clone()),
            limit: Limiter::new("g", state.clone(), Rate::units(&cfg.quota)),
            db: DbLimits::new("g", state.clone(), &cfg.quota),
            elsewhere: AtomicU64::new(0),
            ledger: Default::default(),
            history: cfg.stats.history.then(Default::default),
            reg,
            shared: shared.map(|fdb| {
                Arc::new(Shared {
                    fdb,
                    down: AtomicBool::new(false),
                    full: AtomicBool::new(false),
                    bytes: AtomicU64::new(0),
                    storing: Default::default(),
                    costs: Costs::default(),
                })
            }),
            state,
            backend: Arc::new(Backend::new(&cfg)?),
            dedicated: Default::default(),
            pg_dedicated: Default::default(),
            functions: Default::default(),
            sched: Default::default(),
            refreshes: crate::prefetch::Queue::new(&cfg.prefetch),
            sessions: DashMap::new(),
            conn_ids: DashMap::new(),
            change_lock: Mutex::new(()),
            cfg,
        };
        app.set_quota(quota);
        Ok(app)
    }

    pub fn postgresql(&self) -> bool {
        self.cfg.protocol == crate::config::Protocol::Postgresql
    }
    /// Has this group a part of the local cache for itself?
    pub fn own_local(&self) -> bool {
        self.quota.load().local_size.is_some()
    }
    pub fn local(&self) -> Arc<Local> {
        self.local.load_full()
    }

    /// New limits for the whole group, which apply at once.
    fn set_quota(&self, q: Quota) {
        let old = self.quota.swap(Arc::new(q.clone()));
        self.limit.set(Rate::units(&q));
        self.db.set(&q);
        if old.local_size == q.local_size {
            return;
        }
        let size = q.local_size.map(|s| s.0);
        let now = self.local();
        match (old.local_size, size) {
            (Some(_), Some(s)) => now.resize(s),
            (None, Some(s)) => {
                self.local.store(Arc::new(Local::new(s, self.cfg.cache.max_result.0)));
                now.retain(|e| !Arc::ptr_eq(&e.spec.ctx.stats, &self.reg.stripes));
            }
            _ => self.local.store(self.common.local.clone()),
        }
        self.common.set_part(&self.cfg.cluster, size);
    }

    /// For a user that the server has let in.
    pub fn seat(&self, user: &str) -> Result<Seat, Refused> {
        if self.quota.load().suspended == Some(true) { Err(Refused::Suspended) } else { self.tenants.seat(user) }
    }
    pub fn suspended(&self, user: &str) -> bool {
        self.quota.load().suspended == Some(true) || self.tenants.suspended(user)
    }

    /// Count work for a user. `guess` was taken from the limits before.
    pub fn charge(&self, tenant: &Tenant, guess: u64, cost: u64) {
        add(&self.reg.t().units, cost);
        self.limit.settle(guess, cost);
        add(&tenant.u().units, cost);
        tenant.limit.settle(guess, cost);
    }

    /// The longest run time of a query for a user, in ms: the shorter limit of user and group. 0 = none.
    pub fn db_timeout(&self, tenant: &Tenant) -> u64 {
        [self.db.timeout(), tenant.db.timeout()].into_iter().flatten().min().unwrap_or(0)
    }

    /// Is there room for another result in the shared tier? What this proxy stored since the last look at the real
    /// size is included, and also what it is storing now.
    fn room(&self, s: &Shared, tenant: &Tenant, bytes: u64) -> bool {
        let fits = |used: &AtomicU64, storing: &AtomicU64, max: Option<u64>| {
            max.is_none_or(|m| used.load(Relaxed) + storing.load(Relaxed) + bytes <= m)
        };
        // One result too large for what is left does not mean that others are.
        let full = |used: &AtomicU64, max: Option<u64>| max.is_some_and(|m| used.load(Relaxed) > m / 20 * 19);
        if s.full.load(Relaxed) || tenant.shared_full.load(Relaxed) {
            return false;
        }
        let sums = [
            (&s.bytes, self.quota.load().shared_size.map(|q| q.0)),
            (&self.common.shared_bytes, Some(self.cfg.fdb.max_size.0)),
            (&tenant.shared_bytes, tenant.quota.load().shared_size.map(|q| q.0)),
        ];
        let ok = sums[..2].iter().all(|x| fits(x.0, &s.storing, x.1)) && fits(sums[2].0, &tenant.storing, sums[2].1);
        if !ok && sums[..2].iter().any(|x| full(x.0, x.1)) {
            s.set_full(&self.cfg.cluster, true);
        }
        if !ok && full(sums[2].0, sums[2].1) {
            tenant.shared_full.store(true, Relaxed);
        }
        ok
    }

    /// Is a session where it belongs? Reading from the primary is always correct, so sessions that were placed there
    /// for lack of a replica stay.
    pub fn right_server(&self, c: &Open) -> bool {
        if !self.backend.servers.monitored() {
            return true;
        }
        let v = self.backend.servers.now();
        let is = |s: &Arc<Server>| Arc::ptr_eq(s, &c.server);
        // While there is no primary, there is no better place to go.
        let Some(p) = &v.primary else { return true };
        if c.reads {
            v.reads.iter().any(is) || is(p) && self.cfg.reads.fallback == crate::config::NoReplica::Primary
        } else {
            is(p)
        }
    }

    /// Send sessions away from servers that are no longer right for them. They end when they are idle outside a
    /// transaction, or at once if the server is gone; clients connect again.
    async fn follow_servers(self: Arc<Self>) {
        let mut rx = self.backend.servers.view.subscribe();
        let mut waiting = false;
        loop {
            tokio::select! {
                r = rx.changed() => if r.is_err() { return },
                _ = tokio::time::sleep(Duration::from_secs(1)), if waiting => {}
            }
            let (mut told, mut cut) = (0, 0);
            waiting = false;
            for c in &self.conn_ids {
                if self.right_server(&c) {
                    c.wrong_since.store(0, Relaxed);
                    continue;
                }
                waiting = true;
                let now = now_ms();
                let since = match c.wrong_since.load(Relaxed) {
                    0 => now,
                    t => t,
                };
                c.wrong_since.store(since, Relaxed);
                // The lag of a replica can be unknown for a moment.
                if c.reads && now < since + READS_GRACE_MS {
                    continue;
                }
                let down = c.server.seen.load().down_since;
                if down > 0 && down + GONE_MS < now {
                    cut += 1;
                    c.cut.notify_one();
                } else if !c.told.load(Relaxed) && c.to.try_send(Msg::Leave).is_ok() {
                    told += 1;
                    c.told.store(true, Relaxed);
                }
            }
            if told + cut > 0 {
                let n = &self.cfg.cluster;
                tracing::info!(
                    "{n}: servers have changed: {told} sessions end when idle, {cut} ended with their server"
                );
            }
        }
    }

    pub fn set_policy(&self, mut p: Policy) {
        let old = self.policy.load();
        if p.rules != old.rules || p.flushes != old.flushes || p.unread != old.unread {
            p.generation = old.generation + 1;
            tracing::info!(
                "rules: {} users, {} tables, {} queries",
                p.rules.users.len(),
                p.rules.tables.len(),
                p.rules.queries.len()
            );
            let quota = self.cfg.quota.with(p.rules.quota.as_ref().unwrap_or(&Quota::default())).effective();
            if quota != **self.quota.load() {
                let text = serde_json::to_string(&quota).unwrap_or_default();
                tracing::info!("server group {}: new limits {text}", self.cfg.cluster);
                self.set_quota(quota);
            }
            self.tenants.apply(&p.rules.user_quotas, &self.local());
            self.policy.store(Arc::new(p));
            self.conn_ids.iter().filter(|c| self.suspended(&c.user.lock())).for_each(|c| c.cut.notify_one());
        }
    }

    /// Add what was used since the last time to the records.
    pub async fn account(&self) {
        let shared = |b: Option<&AtomicU64>| b.map_or(0, |b| b.load(Relaxed));
        let t = self.reg.stripes.totals();
        let hits = t.hit_local + t.hit_shared + t.coalesced;
        let sent = t.bytes.iter().sum();
        let refused = t.too_many_connections;
        let whole = Used {
            sums: [t.queries, hits, t.backend_us, t.refresh_us, t.saved_us, sent, t.waited_us, refused, t.units],
            shared_bytes: shared(self.shared.as_ref().map(|s| &s.bytes)),
            connections: self.reg.open.load(Relaxed) + self.elsewhere.load(Relaxed),
        };
        let mut all = vec![(String::new(), whole)];
        for t in &self.tenants.all {
            let u = t.usage();
            let sums = [
                u.queries,
                u.from_cache,
                u.backend_us,
                u.refresh_us,
                u.saved_us,
                u.sent_bytes,
                u.waited_us,
                u.refused,
                u.units,
            ];
            let connections = t.open.load(Relaxed) + t.elsewhere.load(Relaxed);
            all.push((t.name.clone(), Used { sums, shared_bytes: shared(Some(&t.shared_bytes)), connections }));
        }
        if let Err(e) = self.ledger.write(self.state.as_ref(), hour(now_ms()), all).await {
            tracing::debug!("recording usage: {e:#}");
        }
    }

    /// Quotas of connections are for all proxies together.
    async fn count_connections(&self) -> Result<()> {
        let Some(s) = &self.state else { return Ok(()) };
        let mut mine = self.tenants.connections();
        mine.insert(String::new(), self.reg.open.load(Relaxed));
        mine.extend(self.tenants.demand());
        if self.db.slots.on() {
            mine.insert(crate::dbload::DEMAND.into(), self.db.slots.demand());
        }
        let others = s.connections(&self.node, &mine, 6 * self.cfg.fdb.exchange_interval.0).await?;
        self.elsewhere.store(others.iter().filter_map(|(_, n)| n.get("")).sum(), Relaxed);
        self.db.slots.set_elsewhere(&self.node, &others, "");
        self.tenants.set_elsewhere(&self.node, &others);
        Ok(())
    }

    /// Rules at start: from FoundationDB, or from the file.
    pub async fn load_rules(&self) -> Result<()> {
        let from_file = || -> Result<Option<Rules>> {
            let Some(f) = self.cfg.policy.file.as_deref().filter(|f| std::path::Path::new(f).exists()) else {
                return Ok(None);
            };
            let pg = self.postgresql();
            let r: Rules = toml::from_str(&std::fs::read_to_string(f)?).with_context(|| format!("reading {f}"))?;
            let (mut out, mut none) = (Rules::default(), Default::default());
            for c in r.changes() {
                c.check(pg).with_context(|| format!("in {f}"))?.apply(&mut out, &mut none, 0);
            }
            Ok(Some(out))
        };
        let Some(s) = &self.state else {
            if let Some(rules) = from_file()? {
                self.set_policy(Policy { rules, ..Default::default() });
            }
            return Ok(());
        };
        let (mut rules, mut flushes, version, _) = match s.load().await {
            Ok(x) => x,
            // The application needs its database also when the shared cache is not there.
            Err(e) => {
                let e = format!("{e:#}");
                tracing::warn!("{}: FoundationDB does not answer, nothing is cached until then: {e}", self.cfg.cluster);
                self.set_policy(Policy { unread: true, ..Default::default() });
                return Ok(());
            }
        };
        if version == 0 {
            if let Some(r) = from_file()? {
                tracing::info!("importing rules from the policy file into FoundationDB");
                s.change(&r.changes().collect::<Vec<_>>()).await?;
                (rules, flushes, ..) = s.load().await?;
            }
        }
        self.set_policy(Policy { rules, flushes, ..Default::default() });
        Ok(())
    }

    /// Change rules or flush. Takes effect here at once and on other proxies within moments.
    pub async fn change(&self, changes: Vec<Change>) -> Result<()> {
        let changes: Vec<Change> = changes.into_iter().map(|c| c.check(self.postgresql())).collect::<Result<_>>()?;
        for c in &changes {
            if let Change::Quota(None, Some(Quota { local_size: Some(s), .. })) = c {
                self.common.check_part(&self.cfg.cluster, s.0)?;
            }
        }
        if let Some(s) = &self.state {
            s.change(&changes).await?;
            let (rules, flushes, ..) = s.load().await?;
            self.set_policy(Policy { rules, flushes, ..Default::default() });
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

    /// Ask the shared tier for a result that is `good`, if that is worth the time. `wait_until` = how long to wait for
    /// another proxy that runs the query now. None: nobody waits for this result, it is a refresh.
    pub async fn acquire(
        self: &Arc<Self>,
        key: Key,
        d: &Digest,
        good: impl Fn(&Stored) -> bool,
        ttl_ms: u64,
        wait_until: Option<Instant>,
    ) -> Acquired {
        let Some(s) = self.shared.as_ref() else { return Acquired::Run(None) };
        if ttl_ms < self.cfg.fdb.min_ttl.0 {
            inc(&self.reg.t().shared_short_ttl);
            return Acquired::Run(None);
        }
        let Some(lock) = sharing::plan(&self.cfg.fdb, &s.costs, d, key) else {
            inc(&self.reg.t().shared_not_worth);
            return Acquired::Run(None);
        };
        if s.down.load(Relaxed) {
            return Acquired::Run(None);
        }
        // Whether waiting was for nothing says as much about the next time as whether a result was there.
        let found = |yes: bool| {
            if wait_until.is_some() {
                d.found.add(yes as u8 as f64, 32.0);
            }
        };
        let start = Instant::now();
        let us = |t: Instant| t.elapsed().as_micros() as u64;
        let missing = || {
            let t = self.reg.t();
            inc(&t.shared_missing);
            if self.cfg.stats.timing {
                t.times.missing.record(us(start));
            }
            found(false);
        };
        let hit = |e: Stored, start: Instant| {
            let t = self.reg.t();
            inc(&t.shared_found);
            if self.cfg.stats.timing {
                t.times.found.record(us(start));
            }
            found(true);
            Acquired::Hit(e)
        };
        // Results that are probably there are read as of a moment ago, which is twice as fast. But that view can miss that
        // another proxy has just started the query. Look again if it takes long enough to matter; `acquire` always does.
        let likely = d.found.get().is_none_or(|f| f > 0.5);
        let mut recent = likely || lock != Lock::Behind;
        loop {
            match s.fdb.look(key, likely, recent, &good).await {
                Ok(Look::Hit(e)) => {
                    s.costs.look.time(us(start));
                    return hit(e, start);
                }
                Ok(Look::Missing { held: false }) if recent && lock == Lock::Behind => recent = false,
                Ok(Look::Missing { held }) => {
                    s.costs.look.time(us(start));
                    if !held && lock != Lock::First {
                        missing();
                        if self.cfg.fdb.store_uses > 1 && wait_until.is_some() {
                            return Acquired::Later;
                        }
                        return Acquired::Run(Some(Lease::new(self.clone(), s.clone(), key, lock)));
                    }
                    break;
                }
                // The full version below repeats what can be repeated.
                Err(_) => break,
            }
        }
        loop {
            let began = Instant::now();
            match s.fdb.acquire(key, &good).await {
                Ok(Got::Hit(e)) => return hit(e, began),
                Ok(Got::Lease) => {
                    s.costs.lock.time(us(began));
                    missing();
                    return Acquired::Run(Some(Lease::new(self.clone(), s.clone(), key, Lock::First)));
                }
                Ok(Got::Wait(w)) => {
                    inc(&self.reg.t().shared_busy);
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
            if s.down.load(Relaxed) {
                return Acquired::Run(None);
            }
        }
    }

    /// A result that this proxy has kept for itself so far was used again.
    pub fn share(self: &Arc<Self>, e: &Entry) {
        let Some(s) = self.shared.as_ref().filter(|s| !s.down.load(Relaxed)) else { return };
        if e.s.expires < now_ms() + self.cfg.fdb.min_ttl.0 {
            return;
        }
        let mut result = e.s.clone();
        result.wire = e.plain();
        Lease::new(self.clone(), s.clone(), e.key, Lock::No).store(result, e.spec.clone());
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
    /// On their way there.
    storing: Arc<AtomicU64>,
    pub costs: Costs,
}

impl Shared {
    fn set_full(&self, group: &str, full: bool) {
        if full != self.full.swap(full, Relaxed) {
            let what = if full { "full, storing nothing new" } else { "accepting results again" };
            tracing::warn!("{group}: shared cache is {what} ({} bytes)", self.bytes.load(Relaxed));
        }
    }
}

pub enum Acquired {
    Hit(Stored),
    /// Run the query. With a lease, other proxies wait for the result.
    Run(Option<Lease>),
    /// Run the query, and share the result once it has been used often enough. See `App::share`.
    Later,
    /// Another proxy is running it.
    Busy,
}

/// Counts a result as stored while it is on its way. Many at once must not get past a limit.
struct Storing([Arc<AtomicU64>; 2], u64);
impl Storing {
    fn new(sums: [Arc<AtomicU64>; 2], bytes: u64) -> Self {
        sums.iter().for_each(|s| add(s, bytes));
        Storing(sums, bytes)
    }
}
impl Drop for Storing {
    fn drop(&mut self) {
        for s in &self.0 {
            s.fetch_sub(self.1, Relaxed);
        }
    }
}

/// The right to produce one result for all proxies, and to store it. Kept alive while the query runs. The lock and the
/// result are written by one task, so that the lock cannot come after the result and stay.
pub struct Lease {
    app: Arc<App>,
    shared: Arc<Shared>,
    end: Option<oneshot::Sender<(Storing, Stored, Arc<Spec>)>>,
}

impl Lease {
    fn new(app: Arc<App>, shared: Arc<Shared>, key: Key, lock: Lock) -> Self {
        let (tx, rx) = oneshot::channel();
        tokio::spawn(hold(app.clone(), shared.clone(), key, lock, rx));
        Lease { app, shared, end: Some(tx) }
    }
    /// Publish the result in the background.
    pub fn store(mut self, s: Stored, spec: Arc<Spec>) {
        let tenant = &spec.ctx.tenant;
        // The final size is known after compression.
        if !self.app.room(&self.shared, tenant, s.wire.len() as u64 / 4) {
            inc(&tenant.u().not_stored);
            inc(&self.app.reg.t().shared_full);
            return;
        }
        if let Some(e) = self.end.take() {
            let sums = [self.shared.storing.clone(), tenant.storing.clone()];
            let _ = e.send((Storing::new(sums, s.wire.len() as u64), s, spec));
        }
    }
}

async fn hold(
    app: Arc<App>,
    shared: Arc<Shared>,
    key: Key,
    lock: Lock,
    mut end: oneshot::Receiver<(Storing, Stored, Arc<Spec>)>,
) {
    let mut ours = lock == Lock::First;
    if lock == Lock::Behind {
        let start = Instant::now();
        match shared.fdb.take(key).await {
            Ok(free) => {
                shared.costs.lock.time(start.elapsed().as_micros() as u64);
                ours = free;
                add(&app.reg.t().shared_twice, !free as u64);
            }
            Err(e) => app.shared_failed(&shared, &e),
        }
    }
    let result = loop {
        tokio::select! {
            r = &mut end => break r,
            _ = tokio::time::sleep(Duration::from_secs(1)), if ours => { let _ = shared.fdb.renew(key).await; }
        }
    };
    // Counted until its real size is.
    if let Ok((_storing, s, spec)) = result {
        let tenant = &spec.ctx.tenant;
        match shared.fdb.put(key, &s, &tenant.name, &spec.digest.shrink_shared).await {
            Ok(None) => return,
            Ok(Some(size)) => {
                for sum in [&shared.bytes, &app.common.shared_bytes, &tenant.shared_bytes] {
                    add(sum, size);
                }
                app.charge(tenant, 0, Work::Store.cost(s.wire.len() as u64));
                let t = app.reg.t();
                inc(&t.shared_stored);
                add(&t.shared_stored_bytes, s.wire.len() as u64);
                return;
            }
            Err(e) => app.shared_failed(&shared, &e),
        }
    }
    if ours {
        let _ = shared.fdb.release(key).await;
    }
}

/// Measure what the shared cache costs now, also if no query uses it because it was slow.
async fn probe(s: &Shared) -> Result<()> {
    let mut key = [0; 16];
    aws_lc_rs::rand::fill(&mut key).ok().context("random numbers")?;
    let key = u128::from_be_bytes(key);
    let start = Instant::now();
    s.fdb.look(key, true, true, |_| true).await?;
    s.costs.look.time(start.elapsed().as_micros() as u64);
    let start = Instant::now();
    s.fdb.take(key).await?;
    s.costs.lock.time(start.elapsed().as_micros() as u64);
    s.fdb.release(key).await
}

/// Background work: follow rule changes, sweep the shared tier, publish statistics.
pub fn start_tasks(app: &Arc<App>) {
    app.backend.start_monitoring();
    crate::invalidate::start(app);
    if app.backend.servers.monitored() {
        tokio::spawn(app.clone().follow_servers());
    }
    let a = app.clone();
    tokio::spawn(crate::prefetch::run(a));
    let a = app.clone();
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            a.backend.expire_idle();
        }
    });
    let a = app.clone();
    tokio::spawn(async move {
        let mut i = 0;
        loop {
            i = (i + 1) % 4;
            if let Err(e) = a.count_connections().await {
                tracing::debug!("counting connections: {e:#}");
            }
            if i == 0 {
                a.account().await;
            }
            tokio::time::sleep(a.cfg.fdb.exchange_interval.get()).await;
        }
    });
    let a = app.clone();
    tokio::spawn(async move {
        let mut last = Instant::now();
        loop {
            tokio::time::sleep(Duration::from_secs(10)).await;
            let half_lives = last.elapsed().as_secs_f64() / a.cfg.stats.metrics_recent.get().as_secs_f64();
            last = Instant::now();
            let keep = 0.5f64.powf(half_lives);
            if a.cfg.stats.metrics_queries > 0 {
                a.reg.digests.iter().for_each(|d| d.recent.tick(d.load_us(), keep));
            }
            if a.cfg.stats.metrics_users > 0 {
                a.tenants.all.iter().for_each(|t| t.recent.tick(t.usage().units, keep));
            }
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
            while a.policy.load().unread {
                tokio::time::sleep(Duration::from_secs(1)).await;
                match a.load_rules().await {
                    Ok(()) if a.policy.load().unread => {}
                    Ok(()) => tracing::info!("{}: the rules are known now", a.cfg.cluster),
                    Err(e) => tracing::warn!("{}: {e:#}", a.cfg.cluster),
                }
            }
            loop {
                match s.load().await {
                    Ok((rules, flushes, _, changed)) => {
                        a.set_policy(Policy { rules, flushes, ..Default::default() });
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
            let mut i = 0;
            let mut misses = u64::MAX;
            loop {
                let now = a.reg.stripes.totals().miss;
                if i % 2 == 0 && now != std::mem::replace(&mut misses, now) {
                    let _ = probe(&s).await;
                }
                if let (Ok(n), Ok(all)) = (s.fdb.size().await, s.fdb.size_of_all().await) {
                    s.bytes.store(n, Relaxed);
                    a.common.shared_bytes.store(all, Relaxed);
                    let was = s.full.load(Relaxed);
                    // Once full, wait until there is noticeable room.
                    let over = |n: u64, max: u64| n > max || was && n > max / 20 * 19;
                    let full =
                        a.quota.load().shared_size.is_some_and(|q| over(n, q.0)) || over(all, a.cfg.fdb.max_size.0);
                    s.set_full(&a.cfg.cluster, full);
                }
                if let Ok(sizes) = s.fdb.tenant_sizes().await {
                    a.tenants.set_shared(&sizes);
                }
                i = (i + 1) % 4;
                if i == 0 {
                    while matches!(s.fdb.sweep().await, Ok(500..)) {}
                }
                // Spread the work of several proxies.
                let jitter = u64::from_str_radix(&a.node[..4], 16).unwrap_or(0) % 500;
                tokio::time::sleep(Duration::from_millis(1_000 + jitter)).await;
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
        listen: a.cfg.listen.to_string(),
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
