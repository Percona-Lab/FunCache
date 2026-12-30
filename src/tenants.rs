//! Usage and quotas of single users, for servers that many customers share.
//!
//! A result belongs to the user whose query produced it, also if others may use it.

use crate::cache::fdb::Fdb;
use crate::cache::{Entry, Key, Local};
use crate::config::{Quota, TenantBy, Tenants as Settings};
use crate::limiter::Limiter;
use crate::stats::{inc, stripe};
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
        /// Queries that waited because of the limit of database time.
        waited: AtomicU64,
        waited_us: AtomicU64,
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
    usage: [Stripe; 16],
    pub open: AtomicU64,
    /// Connections to other proxies, as of a few seconds ago.
    pub elsewhere: AtomicU64,
    /// In the shared tier, all proxies together.
    pub shared_bytes: AtomicU64,
    pub shared_full: AtomicBool,
    /// What it has in the local tier, oldest first; may contain results that are gone. Only with a quota.
    held: Mutex<VecDeque<(Key, u64)>>,
}

impl Tenant {
    fn new(name: &str, quota: Quota, state: Option<Arc<Fdb>>) -> Self {
        Tenant {
            name: name.into(),
            limit: Limiter::new(&format!("u/{name}"), state, &quota),
            quota: ArcSwap::from_pointee(quota),
            usage: Default::default(),
            open: AtomicU64::new(0),
            elsewhere: AtomicU64::new(0),
            shared_bytes: AtomicU64::new(0),
            shared_full: AtomicBool::new(false),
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
        held.push_back((new.key, new.s.created));
        self.shrink(local, max.0, &mut held);
    }
    fn shrink(&self, local: &Local, max: u64, held: &mut VecDeque<(Key, u64)>) {
        let mut now = self.usage();
        if held.len() as u64 > 2 * now.local_entries + 100 {
            held.retain(|(k, c)| local.map.peek(k).is_some_and(|e| e.s.created == *c));
        }
        // Everyone gets one more chance if it was used since the last look.
        let mut chances = held.len();
        while now.local_bytes > max {
            let Some((key, created)) = held.pop_front() else { break };
            let Some(e) = local.map.peek(&key).filter(|e| e.s.created == created) else { continue };
            if chances > 0 && e.used_since_last_look() {
                chances -= 1;
                held.push_back((key, created));
                continue;
            }
            drop(e);
            local.make_room(&key, created);
            now = self.usage();
        }
    }

    /// New limits, which apply at once.
    fn set(&self, q: Quota, local: &Local) {
        self.limit.set(&q);
        let old = self.quota.swap(Arc::new(q.clone()));
        let Some(max) = q.local_size else { return };
        let mut held = self.held.lock();
        if old.local_size.is_none() {
            // Nobody kept a list until now.
            let mine = |e: &Arc<Entry>| e.spec.ctx.tenant.as_ref().is_some_and(|t| std::ptr::eq(&**t, self));
            let mut all: Vec<_> = local.map.iter().filter(|(_, e)| mine(e)).map(|(k, e)| (k, e.s.created)).collect();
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
    cfg: Settings,
    /// Limits that were set while running.
    set: ArcSwap<BTreeMap<String, Quota>>,
    state: Option<Arc<Fdb>>,
    pub all: DashMap<String, Arc<Tenant>>,
}

impl Tenants {
    pub fn new(cfg: &Settings, state: Option<Arc<Fdb>>) -> Self {
        Tenants { cfg: cfg.clone(), state, ..Default::default() }
    }
    pub fn quota_of(&self, user: &str) -> Quota {
        let q = self.cfg.quota_of(user);
        self.set.load().get(user).map_or(q.clone(), |s| q.with(s)).effective()
    }
    pub fn apply(&self, set: &BTreeMap<String, Quota>, local: &Local) {
        if !self.on() || **self.set.load() == *set {
            return;
        }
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
        self.on() && self.all.get(user).is_some_and(|t| t.suspended())
    }
    /// How many connections each user has here.
    pub fn connections(&self) -> HashMap<String, u64> {
        self.all.iter().map(|t| (t.name.clone(), t.open.load(Relaxed))).filter(|x| x.1 > 0).collect()
    }
    pub fn set_elsewhere(&self, n: &HashMap<String, u64>) {
        self.all.iter().for_each(|t| t.elsewhere.store(n.get(&t.name).copied().unwrap_or(0), Relaxed));
    }
    pub fn on(&self) -> bool {
        self.cfg.by == TenantBy::User
    }

    /// For a user that the server has let in.
    pub fn seat(&self, user: &str) -> Result<Option<Seat>, Refused> {
        if !self.on() {
            return Ok(None);
        }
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
        Ok(Some(seat))
    }

    /// Sizes in the shared tier, by user.
    pub fn set_shared(&self, sizes: &std::collections::HashMap<String, u64>) {
        for t in &self.all {
            let n = sizes.get(&t.name).copied().unwrap_or(0);
            t.shared_bytes.store(n, Relaxed);
            let full = t.quota.load().shared_size.is_some_and(|q| n >= q.0);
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
        let cfg: Settings =
            toml::from_str("by = \"user\"\nquota.max_connections = 2\nusers.big.max_connections = 3").unwrap();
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
            toml::from_str("a = { suspended = true }\nbig = { max_connections = 0, database_time = \"1s\" }").unwrap();
        t.apply(&set, &local);
        assert_eq!(t.seat("a").err(), Some(Refused::Suspended));
        assert!(t.suspended("a") && !t.suspended("big") && t.seat("big").is_ok());
        assert_eq!(t.all.get("big").unwrap().limit.saved_us(), Some(900_000_000));
        t.apply(&Default::default(), &local);
        assert!(t.seat("a").is_ok());
        // Connections to other proxies count.
        t.set_elsewhere(&[("b".to_string(), 2)].into());
        assert_eq!(t.seat("b").err(), Some(Refused::TooMany));
        assert!(Tenants::default().seat("a").unwrap().is_none());
    }
}
