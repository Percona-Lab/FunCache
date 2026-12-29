//! Per-pattern statistics. They show which queries are worth caching and how the cache does on them.

use crate::policy::No;
use crate::sql::{self, Scan, Shape};
use dashmap::DashMap;
use parking_lot::Mutex;
use quick_cache::sync::Cache;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

pub struct Digest {
    pub id: u64,
    pub id_text: String,
    pub text: String,
    pub shape: Shape,
    pub c: Counters,
    pub last_no: Mutex<Option<No>>,
    pub last_seen: AtomicU64,
    /// How many results in a row could not be stored: too large, or with warnings.
    pub not_cacheable: AtomicU32,
}

#[derive(Default)]
pub struct Counters {
    pub calls: AtomicU64,
    pub hit_local: AtomicU64,
    pub hit_shared: AtomicU64,
    /// Answered by waiting for another client's identical query.
    pub coalesced: AtomicU64,
    /// Cacheable, but the server had to be asked.
    pub miss: AtomicU64,
    pub prefetch: AtomicU64,
    pub backend_calls: AtomicU64,
    pub backend_us: AtomicU64,
    pub rows_bytes: AtomicU64,
    /// Repeat sampling, see `Registry::sample`.
    pub sampled: AtomicU64,
    pub repeat: [AtomicU64; 4],
    pub compared: AtomicU64,
    pub same: AtomicU64,
}

pub const REPEAT_WINDOWS_MS: [u64; 4] = [1_000, 10_000, 60_000, 600_000];

impl Digest {
    pub fn new(sql: &[u8], sc: &Scan) -> Self {
        let id = sc.digest(sql);
        Digest {
            id,
            id_text: format!("{id:016x}"),
            text: sc.digest_text(sql),
            shape: sql::shape(sql, sc),
            c: Default::default(),
            last_no: Mutex::new(None),
            last_seen: AtomicU64::new(now_ms()),
            not_cacheable: AtomicU32::new(0),
        }
    }
    pub fn rarely_cacheable(&self) -> bool {
        self.not_cacheable.load(Relaxed) >= 3
    }

    pub fn backend(&self, us: u64, bytes: u64) {
        self.c.backend_calls.fetch_add(1, Relaxed);
        self.c.backend_us.fetch_add(us, Relaxed);
        self.c.rows_bytes.fetch_add(bytes, Relaxed);
    }

    pub fn row(&self) -> Row {
        let g = |a: &AtomicU64| a.load(Relaxed);
        let c = &self.c;
        Row {
            id: self.id_text.clone(),
            text: self.text.clone(),
            tables: self.shape.tables.clone(),
            calls: g(&c.calls),
            hit_local: g(&c.hit_local),
            hit_shared: g(&c.hit_shared),
            coalesced: g(&c.coalesced),
            miss: g(&c.miss),
            prefetch: g(&c.prefetch),
            backend_calls: g(&c.backend_calls),
            backend_us: g(&c.backend_us),
            bytes: g(&c.rows_bytes),
            sampled: g(&c.sampled),
            repeat: [g(&c.repeat[0]), g(&c.repeat[1]), g(&c.repeat[2]), g(&c.repeat[3])],
            compared: g(&c.compared),
            same: g(&c.same),
            not_cached: self.last_no.lock().map(|n| match n {
                No::Block(b) => name(&b),
                n => name(&n),
            }),
        }
    }
}

pub fn name<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v).ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
}

/// Counters of one pattern in transportable form.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Row {
    pub id: String,
    pub text: String,
    pub tables: Vec<String>,
    pub calls: u64,
    pub hit_local: u64,
    pub hit_shared: u64,
    pub coalesced: u64,
    pub miss: u64,
    pub prefetch: u64,
    pub backend_calls: u64,
    pub backend_us: u64,
    pub bytes: u64,
    pub sampled: u64,
    pub repeat: [u64; 4],
    pub compared: u64,
    pub same: u64,
    /// Why the last uncached call was not cached.
    pub not_cached: Option<String>,
}

impl Row {
    pub fn merge(&mut self, o: &Row) {
        macro_rules! add { ($($f:ident),*) => { $(self.$f += o.$f;)* } }
        add!(
            calls,
            hit_local,
            hit_shared,
            coalesced,
            miss,
            prefetch,
            backend_calls,
            backend_us,
            bytes,
            sampled,
            compared,
            same
        );
        for i in 0..4 {
            self.repeat[i] += o.repeat[i];
        }
        self.not_cached = self.not_cached.take().or(o.not_cached.clone());
    }
}

/// Totals for the whole process.
#[derive(Default, Serialize)]
pub struct Totals {
    pub connections: AtomicU64,
    pub connections_open: AtomicU64,
    pub auth_failed: AtomicU64,
    pub queries: AtomicU64,
    pub hit_local: AtomicU64,
    pub hit_shared: AtomicU64,
    pub coalesced: AtomicU64,
    pub miss: AtomicU64,
    pub bypass: AtomicU64,
    pub too_large: AtomicU64,
    pub prefetch_ok: AtomicU64,
    pub prefetch_failed: AtomicU64,
    /// No connection was free to run a refresh.
    pub prefetch_no_connection: AtomicU64,
    /// Another proxy had already refreshed the result.
    pub prefetch_shared: AtomicU64,
    pub pool_reused: AtomicU64,
    pub backend_connects: AtomicU64,
    pub shared_errors: AtomicU64,
    pub shared_full: AtomicU64,
    pub bytes_from_cache: AtomicU64,
}

pub struct Registry {
    pub digests: DashMap<u64, Arc<Digest>>,
    pub totals: Totals,
    /// Recently seen statements: (time, result hash).
    seen: Cache<u128, (u64, u64)>,
}

const MAX_DIGESTS: usize = 20_000;
/// All of the first calls of a pattern are followed to see how often they repeat, then one statement in 8.
const SAMPLE: u128 = 8;
const SAMPLE_ALL: u64 = 5_000;

impl Default for Registry {
    fn default() -> Self {
        Registry { digests: DashMap::new(), totals: Totals::default(), seen: Cache::new(50_000) }
    }
}

impl Registry {
    pub fn digest(&self, sql: &[u8], sc: &Scan) -> Arc<Digest> {
        let id = sc.digest(sql);
        if let Some(d) = self.digests.get(&id) {
            return d.clone();
        }
        if self.digests.len() >= MAX_DIGESTS {
            // Usually an application that writes unique identifiers. Keep what was used lately.
            let mut ages: Vec<u64> = self.digests.iter().map(|d| d.last_seen.load(Relaxed)).collect();
            let mid = ages.len() / 2;
            let cut = *ages.select_nth_unstable(mid).1;
            self.digests.retain(|_, d| d.last_seen.load(Relaxed) > cut);
        }
        self.digests.entry(id).or_insert_with(|| Arc::new(Digest::new(sql, sc))).clone()
    }

    pub fn sampled(d: &Digest, key: u128) -> bool {
        key.is_multiple_of(SAMPLE) || d.c.sampled.load(Relaxed) < SAMPLE_ALL
    }

    /// Record that a statement was seen, with a hash of its result if the server ran it.
    pub fn sample(&self, d: &Digest, key: u128, result: Option<u64>) {
        let now = now_ms();
        d.c.sampled.fetch_add(1, Relaxed);
        let old = self.seen.get(&key);
        if let Some((at, h)) = old {
            let age = now.saturating_sub(at);
            if let Some(i) = REPEAT_WINDOWS_MS.iter().position(|w| age <= *w) {
                d.c.repeat[i].fetch_add(1, Relaxed);
            }
            if let Some(r) = result.filter(|_| h != 0) {
                d.c.compared.fetch_add(1, Relaxed);
                d.c.same.fetch_add((r == h) as u64, Relaxed);
            }
        }
        self.seen.insert(key, (now, result.or(old.map(|o| o.1)).unwrap_or(0)));
    }
}
