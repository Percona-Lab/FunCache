//! Usage and quotas of the users in a server group.
//!
//! A result belongs to the user whose query produced it, also if others may use it.

use crate::cache::fdb::Fdb;
use crate::cache::{Entry, Local};
use crate::config::{Config, Quota};
use crate::dbload::{DEMAND, DbLimits};
use crate::limiter::{Limiter, Rate};
use crate::stats::{Recent, inc, stripe};
use arc_swap::ArcSwap;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};

crate::stats::counters!(
    Usage,
    UsageCounts {
        queries: AtomicU64,
        from_cache: AtomicU64,
        backend_us: AtomicU64,
        refresh_us: AtomicU64,
        saved_us: AtomicU64,
        sent_bytes: AtomicU64,
        local_entries: AtomicU64,
        local_bytes: AtomicU64,
        evicted: AtomicU64,
        refused: AtomicU64,
        not_stored: AtomicU64,
        /// Thousandths of request units.
        units: AtomicU64,
        /// Queries that waited for request units.
        waited: AtomicU64,
        waited_us: AtomicU64,
        /// The limits of the database: queries that waited, that failed after waiting too long, that the server ended
        /// because of `database_timeout`; that would have waited (`database_trial`), or ran longer than allowed.
        db_waited: AtomicU64,
        db_waited_us: AtomicU64,
        db_refused: AtomicU64,
        db_timed_out: AtomicU64,
        db_would_wait: AtomicU64,
        db_overran: AtomicU64,
    }
);

/// Threads use different ones, so that they do not wait for each other.
#[repr(align(128))]
#[derive(Default)]
struct Stripe(Usage);

pub struct Tenant {
    pub name: String,
    pub quota: ArcSwap<Quota>,
    pub limit: Arc<Limiter>,
    pub db: Arc<DbLimits>,
    usage: [Stripe; 16],
    pub open: AtomicU64,
    /// Connections to other proxies, as of a few seconds ago.
    pub elsewhere: AtomicU64,
    /// The most, here and there.
    pub peak: crate::usage::Peak,
    /// In the shared tier, all proxies together.
    pub shared_bytes: AtomicU64,
    /// On their way there.
    pub storing: std::sync::Arc<AtomicU64>,
    pub shared_full: AtomicBool,
    /// Request units.
    pub recent: Recent,
    /// What it has in the local tier, oldest first; may contain results that are gone. Only with a quota.
    held: Mutex<VecDeque<(u64, u64)>>,
}

impl Tenant {
    fn new(name: &str, quota: Quota, state: Option<Arc<Fdb>>) -> Self {
        Tenant {
            name: name.into(),
            limit: Limiter::new(&format!("u/{name}"), state.clone(), Rate::units(&quota)),
            db: DbLimits::new(&format!("u/{name}"), state, &quota),
            quota: ArcSwap::from_pointee(quota),
            usage: Default::default(),
            open: AtomicU64::new(0),
            elsewhere: AtomicU64::new(0),
            peak: Default::default(),
            shared_bytes: AtomicU64::new(0),
            storing: Default::default(),
            shared_full: AtomicBool::new(false),
            recent: Default::default(),
            held: Default::default(),
        }
    }
    pub fn u(&self) -> &Usage {
        &self.usage[stripe()].0
    }
    pub fn usage(&self) -> UsageCounts {
        self.usage.iter().fold(Default::default(), |a: UsageCounts, s| a.plus(&s.0.get()))
    }

    /// After a result of this tenant was put into the local tier: stay within the quota.
    pub fn trim(&self, local: &Local, new: &Entry) {
        let Some(max) = self.quota.load().local_size else { return };
        let mut held = self.held.lock();
        held.push_back((Local::hash(new), new.s.created));
        self.shrink(local, max.0, &mut held);
    }
    /// Is more than this part of its own limit in use?
    pub fn tight(&self, part: f64) -> bool {
        let max = self.quota.load().local_size;
        max.is_some_and(|m| self.usage().local_bytes as f64 > m.0 as f64 * part)
    }
    fn shrink(&self, local: &Local, max: u64, held: &mut VecDeque<(u64, u64)>) {
        let mut now = self.usage();
        if held.len() as u64 > 2 * now.local_entries + 100 {
            held.retain(|(k, c)| local.peek_hash(*k, |e| e.s.created == *c).is_some());
        }
        // Everyone gets one more chance if it was used since the last look.
        let mut chances = held.len();
        while now.local_bytes > max {
            let Some((hash, created)) = held.pop_front() else { break };
            let Some(e) = local.peek_hash(hash, |e| e.s.created == created) else { continue };
            if chances > 0 && e.used_since_last_look() {
                chances -= 1;
                held.push_back((hash, created));
                continue;
            }
            let key = e.key;
            drop(e);
            local.make_room(&key, created);
            now = self.usage();
        }
    }

    /// New limits, which apply at once.
    fn set(&self, q: Quota, local: &Local) {
        self.limit.set(Rate::units(&q));
        self.db.set(&q);
        let old = self.quota.swap(Arc::new(q.clone()));
        let Some(max) = q.local_size else { return };
        let mut held = self.held.lock();
        if old.local_size.is_none() {
            // Nobody kept a list until now.
            let mine = |e: &Arc<Entry>| std::ptr::eq(&*e.spec.ctx.tenant, self);
            let mut all: Vec<_> =
                local.all().iter().filter(|e| mine(e)).map(|e| (Local::hash(e), e.s.created)).collect();
            all.sort_by_key(|x| x.1);
            *held = all.into();
        }
        self.shrink(local, max.0, &mut held);
    }
    pub fn suspended(&self) -> bool {
        self.quota.load().suspended == Some(true)
    }
}

/// Why a user cannot come in.
#[derive(Debug, PartialEq)]
pub enum Refused {
    TooMany,
    Suspended,
}

/// A connection of a tenant.
pub struct Seat(pub Arc<Tenant>);
impl Drop for Seat {
    fn drop(&mut self) {
        self.0.open.fetch_sub(1, Relaxed);
    }
}

#[derive(Default)]
pub struct Tenants {
    /// For every user, and for some.
    every: ArcSwap<Quota>,
    some: ArcSwap<BTreeMap<String, Quota>>,
    /// Limits that were set while running.
    set: ArcSwap<BTreeMap<String, Quota>>,
    state: Option<Arc<Fdb>>,
    pub all: DashMap<String, Arc<Tenant>>,
}

impl Tenants {
    pub fn new(cfg: &Config, state: Option<Arc<Fdb>>) -> Self {
        let t = Tenants { state, ..Default::default() };
        t.configure(cfg);
        t
    }
    /// What the configuration says. Counts from the next `apply` on.
    pub fn configure(&self, cfg: &Config) {
        self.every.store(Arc::new(cfg.user_quota.clone()));
        self.some.store(Arc::new(cfg.user_quotas.clone()));
    }
    pub fn quota_of(&self, user: &str) -> Quota {
        let (set, every, some) = (self.set.load(), self.every.load(), self.some.load());
        // What names the user counts more; of the same kind, what was set while running.
        let all = [Some(&**every), set.get("*"), some.get(user), set.get(user)];
        all.into_iter().flatten().fold(Quota::default(), |a, q| a.with(q)).effective()
    }
    pub fn apply(&self, set: &BTreeMap<String, Quota>, local: &Local) {
        self.set.store(Arc::new(set.clone()));
        let all: Vec<_> = self.all.iter().map(|t| t.clone()).collect();
        for t in all {
            let q = self.quota_of(&t.name);
            if q != **t.quota.load() {
                tracing::info!("user {}: new limits {}", t.name, serde_json::to_string(&q).unwrap_or_default());
                t.set(q, local);
            }
        }
    }
    pub fn suspended(&self, user: &str) -> bool {
        self.all.get(user).is_some_and(|t| t.suspended())
    }
    /// How many connections each user has here.
    pub fn connections(&self) -> HashMap<String, u64> {
        self.all.iter().map(|t| (t.name.clone(), t.open.load(Relaxed))).filter(|x| x.1 > 0).collect()
    }
    /// How many database queries each user with a limit wants to run at the same time.
    pub fn demand(&self) -> HashMap<String, u64> {
        let on = self.all.iter().filter(|t| t.db.slots.on());
        on.map(|t| (format!("{DEMAND}{}", t.name), t.db.slots.demand())).filter(|x| x.1 > 0).collect()
    }
    /// What the other proxies have, by proxy.
    pub fn set_elsewhere(&self, me: &str, others: &[(String, HashMap<String, u64>)]) {
        for t in &self.all {
            let n = others.iter().filter_map(|(_, n)| n.get(&t.name)).sum();
            t.elsewhere.store(n, Relaxed);
            t.peak.see(n + t.open.load(Relaxed));
            t.db.slots.set_elsewhere(me, others, &format!("{DEMAND}{}", t.name));
        }
    }

    /// For a user that the server has let in.
    pub fn seat(&self, user: &str) -> Result<Seat, Refused> {
        // An empty name stands for the whole group in the shared records.
        let user = if user.is_empty() { "(anonymous)" } else { user };
        let known = self.all.get(user).map(|t| t.clone());
        let t = known.unwrap_or_else(|| {
            let new = || Arc::new(Tenant::new(user, self.quota_of(user), self.state.clone()));
            self.all.entry(user.into()).or_insert_with(new).clone()
        });
        let before = t.open.fetch_add(1, Relaxed) + t.elsewhere.load(Relaxed);
        let seat = Seat(t);
        let full = seat.0.quota.load().max_connections.is_some_and(|m| before >= m as u64);
        if full || seat.0.suspended() {
            inc(&seat.0.u().refused);
            return Err(if full { Refused::TooMany } else { Refused::Suspended });
        }
        seat.0.peak.see(before + 1);
        Ok(seat)
    }

    /// Sizes in the shared tier, by user.
    pub fn set_shared(&self, sizes: &std::collections::HashMap<String, u64>) {
        for t in &self.all {
            let n = sizes.get(&t.name).copied().unwrap_or(0);
            t.shared_bytes.store(n, Relaxed);
            // Once full, wait until there is noticeable room.
            let near = |q: &crate::config::Size| n > q.0 || t.shared_full.load(Relaxed) && n > q.0 / 20 * 19;
            let full = t.quota.load().shared_size.as_ref().is_some_and(near);
            if full != t.shared_full.swap(full, Relaxed) {
                tracing::info!("user {}: shared cache quota {}", t.name, if full { "reached" } else { "free again" });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connections() {
        let cfg: Config =
            toml::from_str("user_quota.max_connections = 2\nuser_quotas.big.max_connections = 3").unwrap();
        let t = Tenants::new(&cfg, None);
        let a = t.seat("a").unwrap();
        let _b = t.seat("a").unwrap();
        assert!(t.seat("a").is_err());
        let _other = t.seat("b").unwrap();
        drop(a);
        assert!(t.seat("a").is_ok());
        let _big: Vec<_> = (0..3).map(|_| t.seat("big").unwrap()).collect();
        assert!(t.seat("big").is_err());
        assert_eq!(t.all.get("big").unwrap().usage().refused, 1);
        // New limits replace the configured ones, one by one, and can be taken back.
        let local = Local::new(1 << 20, 1 << 16);
        let set =
            toml::from_str("a = { suspended = true }\nbig = { max_connections = 0, request_units = 1000 }").unwrap();
        t.apply(&set, &local);
        assert_eq!(t.seat("a").err(), Some(Refused::Suspended));
        assert!(t.suspended("a") && !t.suspended("big") && t.seat("big").is_ok());
        assert_eq!(t.all.get("big").unwrap().limit.saved_up(), Some(900_000_000));
        t.apply(&Default::default(), &local);
        assert!(t.seat("a").is_ok());
        // Connections to other proxies count.
        t.set_elsewhere(
            "me",
            &[("p1".into(), [("b".to_string(), 1)].into()), ("p2".into(), [("b".to_string(), 1)].into())],
        );
        assert_eq!(t.seat("b").err(), Some(Refused::TooMany));
        // For everybody, except those with a limit of their own.
        t.apply(&toml::from_str("'*' = { max_connections = 1 }").unwrap(), &local);
        assert_eq!((t.quota_of("new").max_connections, t.quota_of("big").max_connections), (Some(1), Some(3)));
    }
}
