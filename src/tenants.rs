//! Usage and quotas of single users, for servers that many customers share.
//!
//! A result belongs to the user whose query produced it, also if others may use it.

use crate::cache::{Entry, Key, Local};
use crate::config::{Quota, TenantBy, Tenants as Settings};
use crate::stats::{inc, stripe};
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::VecDeque;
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
    }
);

/// Threads use different ones, so that they do not wait for each other.
#[repr(align(128))]
#[derive(Default)]
struct Stripe(Usage);

pub struct Tenant {
    pub name: String,
    pub quota: Quota,
    usage: [Stripe; 16],
    pub open: AtomicU64,
    /// In the shared tier, all proxies together.
    pub shared_bytes: AtomicU64,
    pub shared_full: AtomicBool,
    /// What it has in the local tier, oldest first; may contain results that are gone. Only with a quota.
    held: Mutex<VecDeque<(Key, u64)>>,
}

impl Tenant {
    fn new(name: &str, quota: Quota) -> Self {
        Tenant {
            name: name.into(),
            quota,
            usage: Default::default(),
            open: AtomicU64::new(0),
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
        let Some(max) = self.quota.local_size else { return };
        let mut held = self.held.lock();
        held.push_back((new.key, new.s.created));
        let mut now = self.usage();
        if held.len() as u64 > 2 * now.local_entries + 100 {
            held.retain(|(k, c)| local.map.peek(k).is_some_and(|e| e.s.created == *c));
        }
        // Everyone gets one more chance if it was used since the last look.
        let mut chances = held.len();
        while now.local_bytes > max.0 {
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
    pub all: DashMap<String, Arc<Tenant>>,
}

impl Tenants {
    pub fn new(cfg: &Settings) -> Self {
        Tenants { cfg: cfg.clone(), all: DashMap::new() }
    }
    pub fn on(&self) -> bool {
        self.cfg.by == TenantBy::User
    }

    /// For a user that the server has let in. Err: too many connections.
    pub fn seat(&self, user: &str) -> Result<Option<Seat>, ()> {
        if !self.on() {
            return Ok(None);
        }
        let known = self.all.get(user).map(|t| t.clone());
        let t = known.unwrap_or_else(|| {
            let new = || Arc::new(Tenant::new(user, self.cfg.quota_of(user)));
            self.all.entry(user.into()).or_insert_with(new).clone()
        });
        let before = t.open.fetch_add(1, Relaxed);
        let seat = Seat(t);
        if seat.0.quota.max_connections.is_some_and(|m| before >= m as u64) {
            inc(&seat.0.u().refused);
            return Err(());
        }
        Ok(Some(seat))
    }

    /// Sizes in the shared tier, by user.
    pub fn set_shared(&self, sizes: &std::collections::HashMap<String, u64>) {
        for t in &self.all {
            let n = sizes.get(&t.name).copied().unwrap_or(0);
            t.shared_bytes.store(n, Relaxed);
            let full = t.quota.shared_size.is_some_and(|q| n >= q.0);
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
        let t = Tenants::new(&cfg);
        let a = t.seat("a").unwrap();
        let _b = t.seat("a").unwrap();
        assert!(t.seat("a").is_err());
        let _other = t.seat("b").unwrap();
        drop(a);
        assert!(t.seat("a").is_ok());
        let _big: Vec<_> = (0..3).map(|_| t.seat("big").unwrap()).collect();
        assert!(t.seat("big").is_err());
        assert_eq!(t.all.get("big").unwrap().usage().refused, 1);
        assert!(Tenants::default().seat("a").unwrap().is_none());
    }
}
