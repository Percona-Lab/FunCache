//! State shared by all connections of one proxy process.

use crate::cache::fdb::{self, Fdb};
use crate::cache::{Cmd, Ctx, Key, Local, Same, Spec, Stored};
use crate::config::Quota;
use crate::config::{Config, LiveRules};
use crate::dbload::{DEMAND, DbLimits, PATTERN, Slots};
use crate::invalidate::Changes;
use crate::limiter::{Limiter, Rate, Work};
use crate::live::Live;
use crate::mirror::Mirror;
use crate::mysql::auth::Rsa;
use crate::mysql::backend::{Backend, Dedicated, Exec};
use crate::mysql::tls::{Acceptor, acceptor};
use crate::policy::{Change, Policy, Rules, RunLimit};
use crate::prefetch::Scheduler;
use crate::report::History;
use crate::shared::wire::{self, Answer};
use crate::shared::{Cluster, Peer};
use crate::sharing;
use crate::stats::{Digest, Registry, add, inc, now_ms};
use crate::tenants::{Refused, Seat, Tenant, Tenants};
use crate::topology::Server;
use crate::usage::{Ledger, Used, hour};
use anyhow::{Context, Result};
use arc_swap::{ArcSwap, ArcSwapOption};
use bytes::Bytes;
use dashmap::DashMap;
use futures_util::future::{Either, OptionFuture, select};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc, oneshot, watch};

/// A refresh handed to an idle client session.
pub struct Job {
    pub spec: Arc<Spec>,
    pub cmd: Cmd,
    pub reply: oneshot::Sender<Exec>,
}

/// For a client session, handled when it is idle.
pub enum Msg {
    Refresh(Job),
    /// Its server is no longer the right one, or FunCache stops. Since when it waits.
    Leave(Instant),
    /// It is older than `connection_max_age`.
    Aged,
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
    pub handle: Arc<Handle>,
    /// ms since epoch; 0 = the session is on the right server.
    pub wrong_since: AtomicU64,
    /// `Leave` was sent.
    pub told: AtomicBool,
    pub since: Instant,
    /// `Aged` was sent.
    pub aged: AtomicBool,
    /// End the session, whatever it is doing.
    pub cut: Arc<Notify>,
}

/// How the prefetcher sees a client session.
pub struct Handle {
    /// ms since epoch when the session became idle outside a transaction; 0 = busy.
    pub idle_since: AtomicU64,
    /// It has something that the server forgets when it ends, such as a temporary table.
    pub keeps: AtomicBool,
    pub jobs: mpsc::Sender<Msg>,
}

/// What all server groups in this process share.
pub struct Common {
    pub node: String,
    /// Chosen by people; by default that of the host.
    pub name: String,
    pub about: crate::state::State,
    pub started: u64,
    pub cfg: Live<Config>,
    /// Server groups, in the order of the configuration.
    pub groups: ArcSwap<Vec<Arc<App>>>,
    pub reload: OnceLock<Arc<crate::reload::Reloader>>,
    pub state: Option<Arc<Fdb>>,
    /// The nodes with the shared cache.
    pub cluster: Option<Arc<Cluster>>,
    /// For groups without a part of their own.
    local: Arc<Local>,
    /// The parts of cache.local_size that groups have for themselves.
    parts: Mutex<HashMap<String, u64>>,
    pub rsa: Rsa,
    pub tls: ArcSwapOption<Acceptor>,
    /// The same for PostgreSQL.
    pub pg_tls: ArcSwapOption<Acceptor>,
    pub admin_tls: crate::https::Current,
    /// For requests to cancel a query of PostgreSQL: which server has given out this key.
    pub cancel: DashMap<Bytes, (Arc<App>, Arc<Server>)>,
    /// Client connections of all groups.
    pub open: AtomicU64,
    pub ids: crate::elsewhere::Ids,
    /// How many requests to cancel with an unknown key are passed on at the same time.
    pub strangers: tokio::sync::Semaphore,
    pub ending: crate::drain::Ending,
}

fn host_name() -> String {
    let read = |f: &str| std::fs::read_to_string(f).ok().map(|s| s.trim().to_string()).filter(|s| !s.is_empty());
    read("/proc/sys/kernel/hostname").or_else(|| read("/etc/hostname")).unwrap_or_else(|| "funcache".into())
}

impl Common {
    #[cfg_attr(not(feature = "fdb"), allow(unreachable_code))]
    pub fn new(cfg: Config) -> Result<Self> {
        let mut b = [0u8; 8];
        aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
        let node = u64::from_be_bytes(b);
        let open = |f: &str| Fdb::open(f, &cfg.fdb.prefix, node, cfg.fdb.timeout.0).map(Arc::new);
        let state = cfg.fdb.cluster_file.as_deref().map(open).transpose()?;
        let cluster = state.clone().map(|s| Cluster::new(s, cfg.shared.timeout.get()));
        Ok(Common {
            node: format!("{node:016x}"),
            name: cfg.name.clone().unwrap_or_else(host_name),
            about: Default::default(),
            started: now_ms(),
            state,
            cluster,
            local: Arc::new(Local::new(cfg.cache.local_size.0, cfg.cache.max_result.0)),
            parts: Default::default(),
            rsa: Rsa::generate()?,
            tls: ArcSwapOption::new(acceptor(&cfg.tls, None)?.map(Arc::new)),
            pg_tls: ArcSwapOption::new(acceptor(&cfg.tls, Some("postgresql"))?.map(Arc::new)),
            admin_tls: Arc::new(ArcSwapOption::new(crate::mysql::tls::https(&cfg.admin.tls).context("admin.tls")?)),
            cancel: DashMap::new(),
            open: AtomicU64::new(0),
            ids: crate::elsewhere::Ids::new(cfg.fdb.cluster_file.is_some()),
            strangers: tokio::sync::Semaphore::new(8),
            ending: Default::default(),
            groups: Default::default(),
            reload: Default::default(),
            cfg: Live::new(cfg),
        })
    }

    /// FunCache stops, and whoever has not logged in yet need not go on.
    pub async fn too_late(&self) {
        let _ = self.ending.stopping.subscribe().wait_for(|s| *s).await;
        tokio::time::sleep(self.cfg.shutdown.delay.get() + Duration::from_secs(3)).await;
    }

    /// Give a group a part of local memory for itself, or none. What is left is for the others.
    pub fn set_part(&self, group: &str, size: Option<u64>) {
        let mut parts = self.parts.lock();
        match size {
            Some(s) => parts.insert(group.into(), s),
            None => parts.remove(group),
        };
        drop(parts);
        self.resize();
    }
    /// Memory for the groups without a part for themselves.
    pub fn resize(&self) {
        let parts = self.parts.lock();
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
        let groups = self.groups.load();
        loop {
            let id = self.ids.next();
            if !groups.iter().any(|g| g.conn_ids.contains_key(&id)) {
                return id;
            }
        }
    }
}

/// One server group.
pub struct App {
    pub common: Arc<Common>,
    pub cfg: Live<Config>,
    /// What runs for it, by purpose.
    tasks: Mutex<Vec<(&'static str, tokio::task::AbortHandle)>>,
    /// It was removed from the configuration.
    pub gone: watch::Sender<bool>,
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
    /// Query patterns of which only some may run at the same time.
    pub patterns: DashMap<u64, Arc<Slots>>,
    /// Connections of the group to other proxies.
    pub elsewhere: AtomicU64,
    pub ledger: Ledger,
    pub history: ArcSwapOption<History>,
    local: ArcSwap<Local>,
    /// As it applies now.
    pub quota: ArcSwap<Quota>,
    pub shared: Option<Arc<Shared>>,
    /// Holds rules and statistics; may be a different cluster than `shared`.
    pub state: Option<Arc<Fdb>>,
    pub backend: Arc<Backend>,
    /// Another server gets copies of queries.
    pub mirror: ArcSwapOption<Mirror>,
    pub dedicated: Dedicated,
    /// The same for PostgreSQL: connections of the prefetch account, and the state each was left in.
    pub pg_dedicated: Mutex<Vec<(crate::pgsql::auth::Own, u128)>>,
    pub mongo: crate::mongo::State,
    /// What functions of PostgreSQL do.
    pub functions: Arc<crate::pgsql::names::Functions>,
    pub sched: Scheduler,
    pub refreshes: crate::prefetch::Queue,
    /// What many results have in common.
    pub ctxs: Same<Ctx>,
    pub specs: Same<Spec>,
    /// The warnings of results in the local cache.
    pub told: crate::mysql::warnings::Lists,
    /// Sessions that can run refreshes, by session state.
    pub sessions: DashMap<u128, HashMap<u64, Arc<Handle>>>,
    /// By the connection ids given to clients.
    pub conn_ids: DashMap<u32, Open>,
    /// Did FoundationDB answer the last time?
    pub state_answers: AtomicBool,
    /// Grows with each change of the rules.
    pub rules_version: AtomicU64,
    change_lock: Mutex<()>,
}

/// What has to be made for other settings, and can fail.
pub struct Made {
    pub tls: Option<Arc<tokio_rustls::TlsConnector>>,
    /// Another one, or none, instead of the one there is.
    pub mirror: Option<Option<Arc<Mirror>>>,
}

/// A server that has not answered for this long, and has been replaced, will not answer its sessions either.
const GONE_MS: u64 = 5_000;
/// Sessions stay this long on a replica that is not good enough any more.
const READS_GRACE_MS: u64 = 2_000;

fn pattern_key(id: u64) -> String {
    format!("{PATTERN}{id:016x}")
}

impl App {
    pub fn new(common: &Arc<Common>, cfg: Config) -> Result<Self> {
        let state = common.state.as_ref().map(|s| Arc::new(s.group(&cfg.cluster)));
        let shared = common.cluster.clone().map(|cluster| {
            let mut space = [0; 16];
            space.copy_from_slice(&blake3::hash(cfg.cluster.as_bytes()).as_bytes()[..16]);
            Arc::new(Shared {
                cluster,
                group: cfg.cluster.clone(),
                space: u128::from_be_bytes(space),
                full: AtomicBool::new(false),
                bytes: AtomicU64::new(0),
                storing: Default::default(),
            })
        });
        let reg = Registry::with_room(cfg.stats.sample, (cfg.cache.local_size.0 / 16).clamp(2 << 20, 64 << 20));
        let quota = cfg.quota.clone();
        let backend = Arc::new(Backend::new(&cfg)?);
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
            patterns: Default::default(),
            elsewhere: AtomicU64::new(0),
            ledger: Default::default(),
            history: ArcSwapOption::new(cfg.stats.history.then(Default::default)),
            reg,
            shared,
            state,
            mirror: ArcSwapOption::new(Mirror::new(&cfg, &backend)?),
            backend,
            dedicated: Default::default(),
            pg_dedicated: Default::default(),
            mongo: Default::default(),
            functions: Default::default(),
            sched: Default::default(),
            refreshes: crate::prefetch::Queue::new(&cfg.prefetch),
            ctxs: Same::default(),
            specs: Same::default(),
            told: crate::mysql::warnings::lists(cfg.cache.local_size.0),
            sessions: DashMap::new(),
            conn_ids: DashMap::new(),
            state_answers: AtomicBool::new(true),
            rules_version: AtomicU64::new(0),
            change_lock: Mutex::new(()),
            tasks: Default::default(),
            gone: watch::Sender::new(false),
            cfg: Live::new(cfg),
        };
        app.set_quota(quota);
        Ok(app)
    }
    /// Keep the warnings of a result that is stored.
    pub fn keep_told(&self, key: Key, s: &crate::cache::Times, told: Option<crate::mysql::warnings::Told>) {
        if let Some(t) = told {
            self.told.insert(key, Arc::new(t.of(s.created)));
        }
    }

    /// Run something for as long as this group exists.
    pub fn spawn(&self, purpose: &'static str, f: impl Future<Output = ()> + Send + 'static) {
        let mut all = self.tasks.lock();
        all.retain(|t| !t.1.is_finished());
        let f = crate::log::of_group(&self.cfg.cluster, f);
        all.push((purpose, tokio::spawn(f).abort_handle()));
    }
    pub fn end_tasks(&self, purpose: &str) {
        self.tasks.lock().retain(|t| {
            let ends = t.0 == purpose;
            if ends {
                t.1.abort();
            }
            !ends
        });
    }
    pub fn gone(&self) -> bool {
        *self.gone.borrow()
    }

    /// Other settings while it runs. They were checked before, and `tls` and `mirror` were made with them.
    pub async fn apply(self: &Arc<Self>, cfg: Config, made: Made) {
        let old = self.cfg.clone();
        let differs = |f: fn(&Config) -> String| f(&old) != f(&cfg);
        let log = differs(|c| format!("{:?} {:?}", c.invalidation, c.monitor));
        let servers = log || differs(|c| format!("{:?} {:?} {:?}", c.backend, c.pool, c.reads.max_lag));
        let refreshes = differs(|c| format!("{:?}", c.prefetch));
        let follows = |c: &Config| (c.invalidation.enabled, c.invalidation.writes);
        let quotas = differs(|c| format!("{:?} {:?} {:?}", c.quota, c.user_quota, c.user_quotas));
        self.cfg.set(cfg);
        let cfg = &*self.cfg;
        if servers {
            self.backend.apply(cfg, made.tls);
        }
        if log {
            crate::invalidate::stop(self).await;
            self.changes.set(&cfg.invalidation);
            if follows(&old) != follows(cfg) {
                self.forget_results();
            }
            crate::invalidate::start(self);
        }
        if refreshes {
            self.refreshes.set(&cfg.prefetch);
            self.dedicated.clear();
            self.pg_dedicated.lock().clear();
        }
        match made.mirror {
            Some(new) => self.mirror.swap(new).iter().for_each(|old| old.retire()),
            None => self.mirror.load().iter().for_each(|m| m.apply(&cfg.mirror)),
        }
        if cfg.stats.history != old.stats.history {
            self.history.store(cfg.stats.history.then(Default::default));
        }
        self.reg.set_sample(cfg.stats.sample);
        if quotas {
            self.tenants.configure(cfg);
            self.apply_limits(&self.policy.load().rules);
        }
        // Sessions look at the settings again with their next query.
        self.policy.rcu(|p| Policy { generation: p.generation + 1, ..Policy::clone(p) });
    }
    /// Remove what the local cache has of this group.
    fn forget_results(&self) {
        self.local().retain(|e| !Arc::ptr_eq(&e.spec.ctx.stats, &self.reg.stripes));
    }
    /// The group was removed: what ran for it ends, and its memory is free for others. Its sessions have ended.
    pub async fn remove(&self) {
        crate::invalidate::stop(self).await;
        self.backend.servers.stop();
        self.tasks.lock().drain(..).for_each(|t| t.1.abort());
        if let Some(m) = self.mirror.swap(None) {
            m.retire();
        }
        self.account().await;
        if let Some(s) = &self.state {
            let _ = s.forget_node(&self.node).await;
        }
        self.forget_results();
        self.common.set_part(&self.cfg.cluster, None);
    }

    pub fn mongodb(&self) -> bool {
        self.cfg.protocol == crate::config::Protocol::Mongodb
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
        if self.gone() {
            return Err(Refused::Suspended);
        }
        if self.quota.load().suspended == Some(true) { Err(Refused::Suspended) } else { self.tenants.seat(user) }
    }
    pub fn suspended(&self, user: &str) -> bool {
        self.quota.load().suspended == Some(true) || self.tenants.suspended(user)
    }

    /// What it takes to get a result again that is not in local memory any more: the time of the query, or less if the
    /// shared cache usually has it.
    pub fn cost_us(&self, e: &crate::cache::Entry) -> u64 {
        let (run, d) = (e.s.runtime_us.min(e.best_us) as f64, &e.spec.digest);
        let look = self.shared.as_ref().and_then(|s| s.cluster.look.get());
        let cost = match (look, d.found.get()) {
            (Some(look), Some(found)) if sharing::worth(&self.cfg.shared, Some(look), d, e.key) => {
                run.min(look + (1.0 - found) * run)
            }
            _ => run,
        };
        cost as u64
    }

    /// Count work for a user. `guess` was taken from the limits before.
    pub fn charge(&self, tenant: &Tenant, guess: u64, cost: u64) {
        add(&self.reg.t().units, cost);
        self.limit.settle(guess, cost);
        add(&tenant.u().units, cost);
        tenant.limit.settle(guess, cost);
    }

    /// The longest run time of a query for a user: what the rule for its pattern says, or the shorter limit of user and
    /// group.
    pub fn db_timeout(&self, tenant: &Tenant, d: Option<&Digest>) -> RunLimit {
        let p = self.policy.load();
        if let Some(ms) = d.and_then(|d| p.query(d)?.database_timeout) {
            return RunLimit { ms, exact: true };
        }
        RunLimit::at_most([self.db.timeout(), tenant.db.timeout()].into_iter().flatten().min().unwrap_or(0))
    }
    /// If only some queries of this pattern may run at the same time.
    pub fn slots_of(&self, d: &Digest) -> Option<Arc<Slots>> {
        if self.patterns.is_empty() { None } else { self.patterns.get(&d.id).map(|s| s.clone()) }
    }

    /// Does the quota allow another result in the shared cache? (The nodes make room by themselves.) What this proxy stored since the last look at the real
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
            (&tenant.shared_bytes, tenant.quota.load().shared_size.map(|q| q.0)),
        ];
        let ok = fits(sums[0].0, &s.storing, sums[0].1) && fits(sums[1].0, &tenant.storing, sums[1].1);
        if !ok && full(sums[0].0, sums[0].1) {
            s.set_full(&self.cfg.cluster, true);
        }
        if !ok && full(sums[1].0, sums[1].1) {
            tenant.shared_full.store(true, Relaxed);
        }
        ok
    }

    /// Is a session where it belongs? Reading from the primary is always correct, so sessions that were placed there
    /// for lack of a replica stay.
    pub fn right_server(&self, c: &Open) -> bool {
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
                } else if !c.told.load(Relaxed) && c.to.try_send(Msg::Leave(Instant::now())).is_ok() {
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

    /// `p.rules`: as they are stored.
    pub fn set_policy(&self, mut p: Policy) {
        let old = self.policy.load();
        p.stored = None;
        if !p.rules.emergency.is_empty() {
            let counts = p.rules.effective();
            p.stored = Some(Arc::new(std::mem::replace(&mut p.rules, counts)));
        }
        if p.stored() != old.stored() || p.flushes != old.flushes || p.unread != old.unread {
            p.generation = old.generation + 1;
            tracing::info!(
                "rules: {} users, {} tables, {} queries",
                p.rules.users.len(),
                p.rules.tables.len(),
                p.rules.queries.len()
            );
            self.apply_limits(&p.rules);
            let limited: HashMap<u64, u64> = (p.rules.queries.iter())
                .filter_map(|(id, q)| Some((u64::from_str_radix(id, 16).ok()?, q.database_running?)))
                .collect();
            self.patterns.retain(|id, s| {
                let on = limited.contains_key(id);
                if !on {
                    s.set(0);
                }
                on
            });
            limited.iter().for_each(|(id, max)| self.patterns.entry(*id).or_default().set(*max));
            self.policy.store(Arc::new(p));
            self.conn_ids.iter().filter(|c| self.suspended(&c.user.lock())).for_each(|c| c.cut.notify_one());
        }
    }

    /// From the configuration, and what was set while running.
    fn apply_limits(&self, rules: &Rules) {
        let quota = self.cfg.quota.with(rules.quota.as_ref().unwrap_or(&Quota::default())).effective();
        if quota != **self.quota.load() {
            let text = serde_json::to_string(&quota).unwrap_or_default();
            tracing::info!("server group {}: new limits {text}", self.cfg.cluster);
            self.set_quota(quota);
        }
        self.tenants.apply(&rules.user_quotas, &self.local());
    }

    /// Add what was used since the last time to the records.
    pub async fn account(&self) {
        let _one = self.ledger.one.lock().await;
        let shared = |b: Option<&AtomicU64>| b.map_or(0, |b| b.load(Relaxed));
        let t = self.reg.stripes.totals();
        let hits = t.hit_local + t.hit_shared + t.coalesced;
        let sent = t.bytes.iter().sum();
        let refused = t.too_many_connections;
        let whole = Used {
            sums: [t.queries, hits, t.backend_us, t.refresh_us, t.saved_us, sent, t.waited_us, refused, t.units],
            shared_bytes: shared(self.shared.as_ref().map(|s| &s.bytes)),
            connections: self.reg.peak.get(self.reg.open.load(Relaxed) + self.elsewhere.load(Relaxed)),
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
            let connections = t.peak.get(t.open.load(Relaxed) + t.elsewhere.load(Relaxed));
            all.push((t.name.clone(), Used { sums, shared_bytes: shared(Some(&t.shared_bytes)), connections }));
        }
        let peaks: Vec<_> = all.iter().map(|(name, u)| (name.clone(), u.connections)).collect();
        if let Err(e) = self.ledger.write(self.state.as_ref(), hour(now_ms()), all).await {
            tracing::debug!("recording usage: {e:#}");
            return;
        }
        for (name, n) in peaks {
            match name.as_str() {
                "" => self.reg.peak.written(n),
                _ => _ = self.tenants.all.get(&name).map(|t| t.peak.written(n)),
            }
        }
    }

    /// Quotas of connections are for all proxies together.
    async fn count_connections(&self) -> Result<()> {
        let Some(s) = &self.state else { return Ok(()) };
        let mut mine = self.tenants.connections();
        mine.insert(String::new(), self.reg.open.load(Relaxed));
        mine.extend(self.tenants.demand());
        if self.db.slots.on() {
            mine.insert(DEMAND.into(), self.db.slots.demand());
        }
        let wanted = |p: dashmap::mapref::multiple::RefMulti<u64, Arc<Slots>>| (pattern_key(*p.key()), p.demand());
        mine.extend(self.patterns.iter().map(wanted).filter(|x| x.1 > 0));
        let others = s.connections(&self.node, &mine, 6 * self.cfg.fdb.exchange_interval.0).await?;
        let n = others.iter().filter_map(|(_, n)| n.get("")).sum();
        self.elsewhere.store(n, Relaxed);
        self.reg.peak.see(n + self.reg.open.load(Relaxed));
        self.db.slots.set_elsewhere(&self.node, &others, &DEMAND.to_string());
        self.patterns.iter().for_each(|p| p.set_elsewhere(&self.node, &others, &pattern_key(*p.key())));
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
        let (mut rules, mut flushes, mut version, _) = match s.load().await {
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
                (rules, flushes, version, _) = s.load().await?;
            }
        }
        self.rules_version.store(version, Relaxed);
        self.set_policy(Policy { rules, flushes, ..Default::default() });
        Ok(())
    }

    /// Change rules or flush. Takes effect here at once and on other proxies within moments.
    pub async fn change(&self, changes: Vec<Change>) -> Result<()> {
        self.edit(&|_, _| Ok(changes.clone())).await.map(drop)
    }

    /// Change rules depending on those that are stored, and on their version. `decide` may be asked several times.
    /// Returns the version afterwards.
    pub async fn edit(&self, decide: &fdb::Decide<'_>) -> Result<u64> {
        let seen = AtomicU64::new(0);
        let decide = |r: &Rules, version| {
            seen.store(version, Relaxed);
            let all = decide(r, version)?;
            let all: Vec<Change> = all.into_iter().map(|c| c.check(self.postgresql())).collect::<Result<_>>()?;
            for c in &all {
                if let Change::Quota(None, Some(Quota { local_size: Some(s), .. })) = c {
                    self.common.check_part(&self.cfg.cluster, s.0)?;
                }
            }
            Ok(all)
        };
        if let Some(s) = &self.state {
            if !s.edit(&decide).await?.is_empty() {
                // If this fails, it is changed all the same, and known here in a moment.
                let Ok((rules, flushes, version, _)) = s.load().await else { return Ok(seen.into_inner() + 1) };
                self.rules_version.store(version, Relaxed);
                self.set_policy(Policy { rules, flushes, ..Default::default() });
                return Ok(version);
            }
            return Ok(seen.into_inner());
        }
        let _one = self.change_lock.lock();
        let now = self.policy.load_full();
        let done = decide(now.stored(), self.rules_version.load(Relaxed))?;
        if done.is_empty() {
            return Ok(seen.into_inner());
        }
        let mut p = Policy { rules: now.stored().clone(), ..Policy::clone(&now) };
        done.iter().for_each(|c| c.apply(&mut p.rules, &mut p.flushes, now_ms()));
        if let Some(f) = self.cfg.policy.file.as_ref().filter(|_| p.rules != *now.stored()) {
            let tmp = format!("{f}.tmp");
            std::fs::write(&tmp, toml::to_string(&p.rules)?)
                .and_then(|_| std::fs::rename(&tmp, f))
                .with_context(|| format!("writing {f}"))?;
        }
        self.set_policy(p);
        Ok(self.rules_version.fetch_add(1, Relaxed) + 1)
    }

    /// May rules be changed here while FunCache runs?
    pub fn live_rules(&self) -> bool {
        self.cfg.live_rules.unwrap_or(self.common.cfg.admin.live_rules) == LiveRules::Allow
    }

    /// Ask the shared cache for a result that is `good`, if that is worth the time. `wait_until` = how long to wait for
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
        if ttl_ms < self.cfg.shared.min_ttl.0 {
            inc(&self.reg.t().shared_short_ttl);
            return Acquired::Run(None);
        }
        if !sharing::worth(&self.cfg.shared, s.cluster.look.get(), d, key) {
            inc(&self.reg.t().shared_not_worth);
            return Acquired::Run(None);
        }
        let start = Instant::now();
        let us = || start.elapsed().as_micros() as u64;
        let t = self.reg.t();
        // Whether waiting was for nothing says as much about the next time as whether a result was there.
        let found = |yes: bool| {
            inc(if yes { &t.shared_found } else { &t.shared_missing });
            if self.cfg.stats.timing {
                if yes { &t.times.found } else { &t.times.missing }.record(us());
            }
            if wait_until.is_some() {
                d.found.add(yes as u8 as f64, 32.0);
            }
        };
        let good = |r: &Stored| r.expires > now_ms() && good(r);
        // Nodes know a result by this key only, and calculate places too.
        let at = key ^ s.space;
        // If the node is lost, the one that takes its place keeps the proxies from running the query all at once.
        for _ in 0..2 {
            let Some(route) = s.cluster.route(at, ttl_ms) else { break };
            // Both at once, so that this costs no time.
            let before = async {
                match &route.before {
                    Some(p) => self.look_before(s, at, p, &good).await,
                    None => None,
                }
            };
            let before = std::pin::pin!(before);
            let (asked, before) =
                match select(std::pin::pin!(self.ask(s, at, &route.owner, &good, wait_until)), before).await {
                    Either::Left((r, b)) => (r, Either::Left(b)),
                    Either::Right((b, r)) => (r.await, Either::Right(std::future::ready(b))),
                };
            match asked {
                Ok(Asked::Hit(e)) => {
                    found(true);
                    return Acquired::Hit(e);
                }
                Ok(Asked::Busy) => return Acquired::Busy,
                Ok(Asked::Lease(lease)) => {
                    if let Some((e, data, user)) = before.await {
                        lease.pass_on(&e, data, user);
                        found(true);
                        return Acquired::Hit(e);
                    }
                    found(false);
                    return Acquired::Run(Some(lease));
                }
                Err(e) => {
                    inc(&t.shared_errors);
                    tracing::debug!("cache node {}: {e:#}", route.owner.record.label());
                    // Waited long enough.
                    if start.elapsed() >= self.cfg.shared.timeout.get() {
                        break;
                    }
                }
            }
        }
        Acquired::Run(None)
    }

    /// The node to which the result belongs.
    async fn ask(
        self: &Arc<Self>,
        s: &Arc<Shared>,
        key: Key,
        owner: &Arc<Peer>,
        good: &impl Fn(&Stored) -> bool,
        wait_until: Option<Instant>,
    ) -> Result<Asked> {
        let mut not = 0;
        let mut waited = false;
        // Each round has found a newer result that is of no use either.
        for _ in 0..5 {
            let start = Instant::now();
            let left = wait_until.map(|t| t.saturating_duration_since(start)).unwrap_or_default();
            let r = owner.get(key, not, Some(left)).await?;
            // Before anything else can fail: this gives it back.
            let lease = matches!(r.answer, Answer::Lease).then(|| Lease {
                app: self.clone(),
                shared: s.clone(),
                key,
                owner: Some(owner.clone()),
            });
            if r.waited && !std::mem::replace(&mut waited, true) {
                inc(&self.reg.t().shared_busy);
            }
            if !r.waited {
                s.cluster.look.time(start.elapsed().as_micros() as u64);
            }
            match r.answer {
                Answer::Hit { version } => {
                    let (e, _) = wire::decode(&r.data)?;
                    if good(&e) {
                        return Ok(Asked::Hit(e));
                    }
                    not = version;
                }
                Answer::Lease => return lease.map(Asked::Lease).context("no lease"),
                Answer::Busy => {
                    if !r.waited {
                        inc(&self.reg.t().shared_busy);
                    }
                    return Ok(Asked::Busy);
                }
                a => anyhow::bail!("unexpected answer {a:?}"),
            }
        }
        anyhow::bail!("only outdated results")
    }

    /// The node that had the key before.
    async fn look_before(
        &self,
        s: &Shared,
        key: Key,
        p: &Peer,
        good: &impl Fn(&Stored) -> bool,
    ) -> Option<(Stored, Bytes, String)> {
        let r = p.get(key, 0, None).await.ok()?;
        let e = match r.answer {
            Answer::Hit { .. } => wire::decode(&r.data).ok().filter(|(e, _)| good(e)),
            _ => None,
        };
        add(&s.cluster.moved_results, e.is_some() as u64);
        e.map(|(e, user)| (e, r.data, user))
    }
}

/// What a server group has in the shared cache.
pub struct Shared {
    pub cluster: Arc<Cluster>,
    group: String,
    /// Makes keys of different groups differ.
    space: u128,
    /// The quota of the group is used up.
    pub full: AtomicBool,
    pub bytes: AtomicU64,
    /// On their way there.
    storing: Arc<AtomicU64>,
}

impl Shared {
    fn set_full(&self, group: &str, full: bool) {
        if full != self.full.swap(full, Relaxed) {
            let what = if full { "used up, storing nothing new" } else { "free again" };
            tracing::warn!("{group}: quota of the shared cache {what} ({} bytes)", self.bytes.load(Relaxed));
        }
    }
}

enum Asked {
    Hit(Stored),
    Lease(Lease),
    Busy,
}

pub enum Acquired {
    Hit(Stored),
    /// Run the query. With a lease, other proxies wait for the result.
    Run(Option<Lease>),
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

/// The right to produce one result for all proxies, and to store it. Without a result, dropping it lets another proxy try.
/// The node takes the right back by itself if the connection ends.
pub struct Lease {
    app: Arc<App>,
    shared: Arc<Shared>,
    /// As the nodes know it.
    key: Key,
    /// None: done.
    owner: Option<Arc<Peer>>,
}

impl Lease {
    /// Publish the result in the background.
    pub fn store(mut self, s: Stored, spec: Arc<Spec>) {
        let tenant = &spec.ctx.tenant;
        // The final size is known after compression.
        if !self.app.room(&self.shared, tenant, s.wire.len() as u64 / 4) {
            inc(&tenant.u().not_stored);
            inc(&self.app.reg.t().shared_full);
            return;
        }
        let Some(leased) = self.owner.take() else { return };
        let (app, shared, key) = (self.app.clone(), self.shared.clone(), self.key);
        let storing = Storing::new([shared.storing.clone(), tenant.storing.clone()], s.wire.len() as u64);
        tokio::spawn(async move {
            // Counted until its real size is.
            let _storing = storing;
            let tenant = &spec.ctx.tenant;
            // The nodes may have changed while the query ran.
            let owner = shared.cluster.route(key, 0).map_or(leased.clone(), |r| r.owner);
            let put = async {
                let data = wire::encode(&s, &tenant.name, &spec.digest.shrink_shared)?;
                owner.put(key, &shared.group, &tenant.name, (s.created, s.expires), data).await
            };
            let r = put.await;
            // Storing a result ends the lease there.
            if r.is_err() || !Arc::ptr_eq(&owner, &leased) {
                leased.release(key).await;
            }
            match r {
                Ok(Answer::Stored { size }) => {
                    add(&shared.bytes, size);
                    add(&tenant.shared_bytes, size);
                    app.charge(tenant, 0, Work::Store.cost(s.wire.len() as u64));
                    let t = app.reg.t();
                    inc(&t.shared_stored);
                    add(&t.shared_stored_bytes, s.wire.len() as u64);
                }
                Ok(_) => {}
                Err(e) => {
                    inc(&app.reg.t().shared_errors);
                    tracing::debug!("cache node {}: {e:#}", owner.record.label());
                }
            }
        });
    }
    /// The result was still where the key belonged before. From now on it is here.
    fn pass_on(mut self, s: &Stored, data: Bytes, user: String) {
        let Some(owner) = self.owner.take() else { return };
        let (key, group, times) = (self.key, self.shared.group.clone(), (s.created, s.expires));
        tokio::spawn(async move {
            if owner.put(key, &group, &user, times, data).await.is_err() {
                owner.release(key).await;
            }
        });
    }
}
impl Drop for Lease {
    fn drop(&mut self) {
        let Some(owner) = self.owner.take() else { return };
        let key = self.key;
        if let Ok(rt) = tokio::runtime::Handle::try_current() {
            rt.spawn(async move { owner.release(key).await });
        }
    }
}

/// Measure what the shared cache costs now, also if no query uses it because it was slow.
async fn probe(c: &Cluster) -> Result<()> {
    let mut key = [0; 16];
    aws_lc_rs::rand::fill(&mut key).ok().context("random numbers")?;
    let key = u128::from_be_bytes(key);
    let Some(r) = c.route(key, 0) else { return Ok(()) };
    let start = Instant::now();
    r.owner.get(key, 0, None).await?;
    c.look.time(start.elapsed().as_micros() as u64);
    Ok(())
}

/// Background work: follow rule changes, sweep the shared tier, publish statistics.
pub fn start_tasks(app: &Arc<App>) {
    if let Some(s) = &app.state {
        app.backend.servers.with_others();
        app.spawn("work", crate::writer::agree(app.backend.servers.clone(), s.clone()));
    }
    crate::log::in_group(&app.cfg.cluster, || app.backend.start_monitoring());
    crate::invalidate::start(app);
    app.spawn("servers", app.clone().follow_servers());
    let a = app.clone();
    let rt = tokio::runtime::Handle::current();
    let _ = std::thread::Builder::new().name("schedule".into()).spawn(move || {
        // It starts refreshes there.
        let _rt = rt.enter();
        crate::prefetch::run(a)
    });
    let a = app.clone();
    let _ = std::thread::Builder::new().name("expire".into()).spawn(move || crate::prefetch::expire(a));
    let a = app.clone();
    app.spawn("work", async move {
        loop {
            tokio::time::sleep(Duration::from_secs(5)).await;
            a.backend.expire_idle();
        }
    });
    let a = app.clone();
    app.spawn("work", async move {
        let mut i = 0;
        loop {
            i = (i + 1) % 4;
            let r = a.count_connections().await;
            a.state_answers.store(r.is_ok(), Relaxed);
            if let Err(e) = r {
                tracing::debug!("counting connections: {e:#}");
            }
            if i == 0 {
                a.account().await;
            }
            tokio::time::sleep(a.cfg.fdb.exchange_interval.get()).await;
        }
    });
    let a = app.clone();
    app.spawn("work", async move {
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
    let a = app.clone();
    app.spawn("history", async move {
        loop {
            tokio::time::sleep(Duration::from_secs(60)).await;
            a.history.load().iter().for_each(|h| h.tick(&a.reg));
        }
    });
    if let Some(s) = app.state.clone() {
        let a = app.clone();
        app.spawn("work", async move {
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
                    Ok((rules, flushes, version, changed)) => {
                        a.rules_version.store(version, Relaxed);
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
        app.spawn("work", async move {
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
        app.spawn("work", async move {
            if let Some(Err(e)) = OptionFuture::from(a.state.as_ref().map(|s| s.forget_results())).await {
                tracing::debug!("removing results of older versions: {e:#}");
            }
            let mut i = 0;
            let mut misses = u64::MAX;
            loop {
                let now = a.reg.stripes.totals().miss;
                if i == 0 && now != std::mem::replace(&mut misses, now) {
                    let _ = probe(&s.cluster).await;
                }
                i = (i + 1) % 2;
                let nodes = s.cluster.up();
                let mut users: HashMap<String, u64> = HashMap::new();
                let mut all = true;
                for r in futures_util::future::join_all(nodes.iter().map(|n| n.ask_stats(&a.cfg.cluster))).await {
                    match r {
                        Ok(n) => n.users.into_iter().for_each(|(u, b)| *users.entry(u).or_default() += b),
                        Err(_) => all = false,
                    }
                }
                if all {
                    let used = users.values().sum();
                    s.bytes.store(used, Relaxed);
                    a.tenants.set_shared(&users);
                    let was = s.full.load(Relaxed);
                    // Once full, wait until there is noticeable room.
                    let max = a.quota.load().shared_size.map(|q| q.0);
                    s.set_full(&a.cfg.cluster, max.is_some_and(|m| used > m || was && used > m / 20 * 19));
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
    #[serde(default)]
    pub name: String,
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
        name: a.common.name.clone(),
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
    // Patterns that were forgotten to make room.
    let known: std::collections::HashSet<String> = a.reg.digests.iter().map(|d| d.id_text.clone()).collect();
    let gone: Vec<String> = last.keys().filter(|id| !known.contains(*id)).cloned().collect();
    for part in gone.chunks(1000) {
        s.publish(&a.node, info.clone(), part.iter().map(|id| (id.clone(), vec![])).collect()).await?;
    }
    last.retain(|id, _| known.contains(id));
    last.shrink_to(2 * known.len());
    for n in s.nodes().await? {
        if let Ok(n) = serde_json::from_slice::<NodeInfo>(&n) {
            if n.seen + 3_600_000 < now_ms() {
                s.forget_node(&n.node).await?;
            }
        }
    }
    Ok(())
}
