//! Results that come in several parts.
//!
//! The client gets the first part and a number, with which it asks for the next, on any connection. Clients get numbers
//! from us instead of those of the server: some of these results come from memory, and for the others nobody can fetch a
//! part past this proxy, which then would be missing in what is stored.

use crate::app::{Acquired, App};
use crate::cache::{Cmd, Entry, Key, Spec, Stored, Times};
use crate::stats::{Digest, now_ms};
use crate::topology::Server;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// As the server does it: cursors that nobody uses end after 10 minutes.
const IDLE_MS: u64 = 600_000;
/// Each keeps its result in memory, also after it has left the cache.
const MAX: usize = 50_000;
/// The first byte of all our numbers, to know them again. Of those of a server, one in 128 is the same.
const OURS: i64 = 0x46;

/// What is needed to store a result later.
pub struct Plan {
    pub key: Key,
    pub spec: Arc<Spec>,
    pub cmd: Cmd,
    pub created: u64,
    pub pos: u64,
    pub ttl_ms: u64,
    pub client_run: u64,
    pub prefetch: Option<bool>,
}

/// The parts that have come so far.
pub struct Parts {
    pub docs: Vec<u8>,
    pub us: u64,
    pub load: f32,
    /// How many documents are missing until the limit of the query. Clients stop there, and the server says only if
    /// asked again that nothing comes any more.
    pub left: u64,
    /// Comes a moment after the first part.
    pub plan: Option<Plan>,
}

pub enum Source {
    /// A result in memory: as it is, or without compression. And where the next part begins.
    Memory {
        entry: Arc<Entry>,
        plain: Option<Bytes>,
        at: usize,
    },
    Server {
        id: i64,
        server: Arc<Server>,
        parts: Option<Parts>,
    },
}

pub struct Cursor {
    pub user: String,
    pub digest: Arc<Digest>,
    used: AtomicU64,
    pub source: Mutex<Source>,
}

#[derive(Default)]
pub struct Cursors {
    all: DashMap<i64, Arc<Cursor>>,
    cleaned: AtomicU64,
    /// When we last complained about a number that nobody knows.
    complained: AtomicU64,
    /// Bytes of results that are not complete.
    pub held: AtomicU64,
}

/// Probably from us, or from another proxy.
pub fn like_ours(id: i64) -> bool {
    id >> 56 == OURS
}

impl Cursors {
    /// None = too many.
    pub fn add(&self, user: &str, digest: Arc<Digest>, source: Source) -> Option<i64> {
        let now = now_ms();
        let before = self.cleaned.load(Relaxed);
        if now > before + 60_000 && self.cleaned.compare_exchange(before, now, Relaxed, Relaxed).is_ok() {
            self.all.retain(|_, c| c.used.load(Relaxed) + IDLE_MS > now || !self.forget(c));
        }
        if self.all.len() >= MAX {
            return None;
        }
        let c = Arc::new(Cursor { user: user.into(), digest, used: AtomicU64::new(now), source: Mutex::new(source) });
        loop {
            let mut b = [0u8; 8];
            aws_lc_rs::rand::fill(&mut b).ok()?;
            let id = i64::from_le_bytes(b) & ((1 << 56) - 1) | OURS << 56;
            if let dashmap::Entry::Vacant(v) = self.all.entry(id) {
                v.insert(c);
                return Some(id);
            }
        }
    }
    /// A client has asked for a part of a result that another proxy has, or that is long gone.
    pub fn strange(&self) {
        let (now, before) = (now_ms(), self.complained.load(Relaxed));
        if now > before + 600_000 && self.complained.compare_exchange(before, now, Relaxed, Relaxed).is_ok() {
            tracing::warn!(
                "a client has asked for the next part of a result that this proxy does not have. If several proxies \
                 are behind one address, clients need loadBalanced=true (docs/mongodb.md)"
            );
        }
    }
    pub fn get(&self, id: i64) -> Option<Arc<Cursor>> {
        let c = self.all.get(&id)?.clone();
        c.used.store(now_ms(), Relaxed);
        Some(c)
    }
    pub fn remove(&self, id: i64) -> Option<Arc<Cursor>> {
        let c = self.all.remove(&id)?.1;
        self.forget(&c);
        Some(c)
    }
    /// The parts are of no use any more.
    fn forget(&self, c: &Cursor) -> bool {
        if let Source::Server { parts, .. } = &mut *c.source.lock() {
            self.drop_parts(parts);
        }
        true
    }
    pub fn drop_parts(&self, parts: &mut Option<Parts>) -> Option<Parts> {
        let p = parts.take()?;
        self.held.fetch_sub(p.docs.len() as u64, Relaxed);
        Some(p)
    }
}

/// All parts are there.
pub fn store(app: &Arc<App>, p: Parts) {
    let Some(plan) = p.plan else { return };
    let times = Times {
        created: plan.created,
        expires: plan.created + plan.ttl_ms,
        pos: plan.pos,
        runtime_us: p.us,
        client_run: plan.client_run,
    };
    plan.spec.digest.not_cacheable.store(0, Relaxed);
    let s = Stored { times, status_at: vec![], load: p.load, wire: p.docs.into() };
    crate::prefetch::insert(app, Entry::new(plan.key, &s, plan.spec.clone(), &plan.cmd), plan.prefetch);
    if app.shared.is_none() {
        return;
    }
    // For the others. While the client was fetching the parts, nobody was made to wait for it.
    let app = app.clone();
    tokio::spawn(async move {
        let newer = |x: &Stored| x.created >= plan.created;
        if let Acquired::Run(Some(l)) = app.acquire(plan.key, &plan.spec.digest, newer, plan.ttl_ms, None).await {
            l.store(s, plan.spec.clone());
        }
    });
}
