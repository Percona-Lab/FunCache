//! Statistics: what the cache does for each query pattern and in total, and which other queries are worth caching.
//!
//! Counting is always on and costs a few additions per query. What costs more can be switched off, see `[stats]`.

use crate::app::App;
use crate::policy::No;
use crate::sharing::Avg;
use crate::sql::{self, Scan, Shape};
use dashmap::DashMap;
use parking_lot::Mutex;
use quick_cache::sync::Cache;
use serde::{Deserialize, Serialize};
use std::cell::Cell as StdCell;
use std::ops::Deref;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed};

pub fn now_ms() -> u64 {
    std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_millis() as u64).unwrap_or(0)
}

/// Add to a counter.
pub fn add(c: &AtomicU64, n: u64) {
    c.fetch_add(n, Relaxed);
}
pub fn inc(c: &AtomicU64) {
    add(c, 1);
}

/// A counter, or several, and its plain value.
pub trait Count {
    type V: Copy;
    fn get(&self) -> Self::V;
    fn plus(a: Self::V, b: Self::V) -> Self::V;
    fn minus(a: Self::V, b: Self::V) -> Self::V;
}
impl Count for AtomicU64 {
    type V = u64;
    fn get(&self) -> u64 {
        self.load(Relaxed)
    }
    // Wrapping: counters are read while they change, so that a sum can be a little behind an earlier one.
    fn plus(a: u64, b: u64) -> u64 {
        a.wrapping_add(b)
    }
    fn minus(a: u64, b: u64) -> u64 {
        a.wrapping_sub(b)
    }
}
impl<const N: usize> Count for [AtomicU64; N] {
    type V = [u64; N];
    fn get(&self) -> [u64; N] {
        std::array::from_fn(|i| self[i].load(Relaxed))
    }
    fn plus(a: [u64; N], b: [u64; N]) -> [u64; N] {
        std::array::from_fn(|i| a[i].wrapping_add(b[i]))
    }
    fn minus(a: [u64; N], b: [u64; N]) -> [u64; N] {
        std::array::from_fn(|i| a[i].wrapping_sub(b[i]))
    }
}

/// A set of counters, and a second struct with their values at one moment.
macro_rules! counters {
    ($(#[$d:meta])* $live:ident, $plain:ident { $($(#[$m:meta])* $f:ident : $t:ty),* $(,)? }) => {
        $(#[$d])*
        #[derive(Default)]
        pub struct $live { $($(#[$m])* pub $f: $t,)* }
        #[derive(Clone, Copy, Debug, Default, serde::Serialize, serde::Deserialize)]
        #[serde(default)]
        pub struct $plain { $(pub $f: <$t as $crate::stats::Count>::V,)* }
        impl $live {
            pub fn get(&self) -> $plain {
                $plain { $($f: $crate::stats::Count::get(&self.$f),)* }
            }
        }
        impl $plain {
            pub fn plus(&self, o: &Self) -> Self {
                $plain { $($f: <$t as $crate::stats::Count>::plus(self.$f, o.$f),)* }
            }
            #[allow(dead_code)]
            pub fn minus(&self, o: &Self) -> Self {
                $plain { $($f: <$t as $crate::stats::Count>::minus(self.$f, o.$f),)* }
            }
        }
    };
}

pub(crate) use counters;

counters!(
    /// Per query pattern.
    Counters,
    Counts {
        calls: AtomicU64,
        hit_local: AtomicU64,
        hit_shared: AtomicU64,
        /// Answered by waiting for another client's identical query.
        coalesced: AtomicU64,
        /// Cacheable, but the server had to be asked.
        miss: AtomicU64,
        /// Of these, because data had changed since the result was stored; and how many of the results were younger
        /// than each of the `TTLS_MS`.
        changed: AtomicU64,
        changed_age: [AtomicU64; 4],
        /// Queries run on the server, by clients and refreshes.
        backend_calls: AtomicU64,
        backend_us: AtomicU64,
        bytes: AtomicU64,
        /// What the answers from the cache would have taken on the server.
        saved_us: AtomicU64,
        /// Refreshes that ran the query, and their part of `backend_us`.
        refresh: AtomicU64,
        refresh_us: AtomicU64,
        /// Refreshes that returned the same as before.
        refresh_same: AtomicU64,
        /// Refreshed results that are gone from the cache: used at least once, with their number of uses, ...
        refresh_used: AtomicU64,
        refresh_used_us: AtomicU64,
        refresh_hits: AtomicU64,
        /// ... or never used.
        refresh_unused: AtomicU64,
        refresh_unused_us: AtomicU64,
        /// Waited for a limit of the database, of whatever kind; and got an error instead of an answer: blocked, or
        /// waited too long.
        waited: AtomicU64,
        waited_us: AtomicU64,
        refused: AtomicU64,
        /// Popular results that expired without a refresh.
        refresh_missed: AtomicU64,
        refresh_missed_us: AtomicU64,
        /// See `Registry::sample`: calls followed; how many a cache with each of the `TTLS_MS` would have
        /// answered; for how many of these the right result is known; how many would have been outdated.
        sampled: AtomicU64,
        would_hit: [AtomicU64; 4],
        checked: [AtomicU64; 4],
        outdated: [AtomicU64; 4],
    }
);

counters!(
    /// For the whole process.
    Totals,
    TotalCounts {
        connections: AtomicU64,
        auth_failed: AtomicU64,
        queries: AtomicU64,
        hit_local: AtomicU64,
        hit_shared: AtomicU64,
        coalesced: AtomicU64,
        miss: AtomicU64,
        /// Of these, because data had changed since the result was stored; how many of the results were younger than
        /// each of the `TTLS_MS`; and because changes were not known.
        changed: AtomicU64,
        changed_age: [AtomicU64; 4],
        unconfirmed: AtomicU64,
        bypass: AtomicU64,
        /// Bytes sent, by `Source`.
        bytes: [AtomicU64; SOURCES],
        /// Why queries went to the server without a look into the cache, and their time there. See `No::index`.
        not_cached: [AtomicU64; No::COUNT],
        not_cached_us: [AtomicU64; No::COUNT],
        backend_calls: AtomicU64,
        backend_us: AtomicU64,
        backend_errors: AtomicU64,
        saved_us: AtomicU64,
        too_large: AtomicU64,
        /// Refused because of max_connections or the quota.
        too_many_connections: AtomicU64,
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
        /// In the local cache now, for this group. Results still being sent to a client are included.
        local_entries: AtomicU64,
        local_bytes: AtomicU64,
        /// Those of them that are compressed, and the bytes that this saves.
        local_packed: AtomicU64,
        local_saved: AtomicU64,
        /// Time to compress for the local cache; decompressions and their time; results put back uncompressed because
        /// they were used often.
        pack_us: AtomicU64,
        unpacked: AtomicU64,
        unpack_ns: AtomicU64,
        unpacked_for_good: AtomicU64,
        /// Results that left the local cache to make room, and at the end of their TTL.
        evicted: AtomicU64,
        expired: AtomicU64,
        /// The result had been evicted although still valid: found in the shared tier, or not found any more.
        early_shared: AtomicU64,
        early_miss: AtomicU64,
        refresh: AtomicU64,
        refresh_us: AtomicU64,
        refresh_same: AtomicU64,
        refresh_used: AtomicU64,
        refresh_used_us: AtomicU64,
        refresh_hits: AtomicU64,
        refresh_unused: AtomicU64,
        refresh_unused_us: AtomicU64,
        refresh_missed: AtomicU64,
        refresh_missed_us: AtomicU64,
        refresh_failed: AtomicU64,
        /// No connection was free to run a refresh.
        refresh_no_connection: AtomicU64,
        /// Another proxy had already refreshed the result.
        refresh_shared: AtomicU64,
        /// Lookups in the shared tier: found, not found, being produced by another proxy, failed.
        shared_found: AtomicU64,
        shared_missing: AtomicU64,
        shared_busy: AtomicU64,
        shared_errors: AtomicU64,
        shared_stored: AtomicU64,
        shared_stored_bytes: AtomicU64,
        /// Not stored there: quota used up, TTL below `shared.min_ttl`.
        shared_full: AtomicU64,
        shared_short_ttl: AtomicU64,
        /// Left alone, because asking takes longer than it saves.
        shared_not_worth: AtomicU64,
        pool_reused: AtomicU64,
    }
);

/// Where an answer came from.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Source {
    Local,
    Shared,
    /// Another client's identical query.
    Waited,
    /// Cacheable, but not in the cache.
    Miss,
    /// Not cacheable.
    Direct,
}
pub const SOURCES: usize = 5;
pub const SOURCE_NAMES: [&str; SOURCES] = ["local", "shared", "waited", "database", "not_cached"];

/// Upper limits in microseconds; one more bucket holds everything above.
pub const BUCKETS_US: [u64; 19] = [
    20, 50, 100, 200, 500, 1_000, 2_000, 5_000, 10_000, 20_000, 50_000, 100_000, 200_000, 500_000, 1_000_000,
    2_000_000, 5_000_000, 10_000_000, 30_000_000,
];
const B: usize = BUCKETS_US.len() + 1;

counters!(Hist, HistCounts { n: [AtomicU64; B], us: AtomicU64 });

impl Hist {
    pub fn record(&self, us: u64) {
        inc(&self.n[BUCKETS_US.partition_point(|b| *b < us)]);
        add(&self.us, us);
    }
}
impl HistCounts {
    pub fn count(&self) -> u64 {
        self.n.iter().sum()
    }
    /// Milliseconds, estimated within the bucket like Prometheus does.
    pub fn quantile(&self, q: f64) -> Option<f64> {
        let total = self.count();
        let (want, mut seen) = (q * total as f64, 0.0);
        for (i, &n) in self.n.iter().enumerate().filter(|x| *x.1 > 0) {
            if seen + n as f64 >= want {
                let lo = if i == 0 { 0 } else { BUCKETS_US[i - 1] } as f64;
                let hi = BUCKETS_US.get(i).map_or(lo, |b| *b as f64);
                return Some((lo + (hi - lo) * (want - seen) / n as f64) / 1000.0);
            }
            seen += n as f64;
        }
        None
    }
    pub fn avg(&self) -> Option<f64> {
        (self.count() > 0).then(|| self.us as f64 / self.count() as f64 / 1000.0)
    }
}

counters!(
    Times,
    TimesCounts {
        /// From the arrival of a query to the end of its answer.
        local: Hist,
        shared: Hist,
        waited: Hist,
        miss: Hist,
        direct: Hist,
        /// Of one lookup in the shared tier. Without a result it includes taking the lock, if the query waits for it.
        found: Hist,
        missing: Hist,
    }
);
impl Count for Hist {
    type V = HistCounts;
    fn get(&self) -> HistCounts {
        Hist::get(self)
    }
    fn plus(a: HistCounts, b: HistCounts) -> HistCounts {
        a.plus(&b)
    }
    fn minus(a: HistCounts, b: HistCounts) -> HistCounts {
        a.minus(&b)
    }
}
impl Times {
    pub fn of(&self, s: Source) -> &Hist {
        match s {
            Source::Local => &self.local,
            Source::Shared => &self.shared,
            Source::Waited => &self.waited,
            Source::Miss => &self.miss,
            Source::Direct => &self.direct,
        }
    }
}
impl TimesCounts {
    pub fn all(&self) -> [&HistCounts; SOURCES] {
        [&self.local, &self.shared, &self.waited, &self.miss, &self.direct]
    }
}

/// One set of counters per thread (roughly), so that threads do not slow each other down.
#[repr(align(128))]
#[derive(Default)]
pub struct Stripe {
    totals: Totals,
    pub times: Times,
    /// Clients now, by `Doing`. A client may be added in one stripe and taken away in another: only the sum counts.
    doing: [AtomicU64; 2],
}
impl Deref for Stripe {
    type Target = Totals;
    fn deref(&self) -> &Totals {
        &self.totals
    }
}

/// What a client connection does.
#[derive(Clone, Copy, PartialEq)]
pub enum Doing {
    /// Waits for an answer, or receives it.
    Active,
    /// Nothing, but it has a transaction or table locks open.
    InTransaction,
    Idle,
}
/// Keeps count of what one client does.
pub struct Client(Arc<App>, Doing);
impl Client {
    pub fn new(app: Arc<App>) -> Self {
        Client(app, Doing::Idle)
    }
    pub fn now(&mut self, d: Doing) {
        if d != self.1 {
            let s = &self.0.reg.t().doing;
            if let Some(c) = s.as_slice().get(self.1 as usize) {
                c.fetch_sub(1, Relaxed);
            }
            if let Some(c) = s.as_slice().get(d as usize) {
                c.fetch_add(1, Relaxed);
            }
            self.1 = d;
        }
    }
}
impl Drop for Client {
    fn drop(&mut self) {
        self.now(Doing::Idle);
    }
}

const STRIPES: usize = 16;
#[derive(Default)]
pub struct Stripes {
    all: [Stripe; STRIPES],
    /// The recording of the server group.
    pub trace: crate::trace::Trace,
}

/// The one of `STRIPES` sets that this thread uses.
pub fn stripe() -> usize {
    static NEXT: AtomicUsize = AtomicUsize::new(0);
    thread_local!(static ME: StdCell<usize> = StdCell::new(NEXT.fetch_add(1, Relaxed) % STRIPES));
    ME.get()
}

impl Stripes {
    pub fn mine(&self) -> &Stripe {
        &self.all[stripe()]
    }
    pub fn totals(&self) -> TotalCounts {
        self.all.iter().fold(Default::default(), |a: TotalCounts, s| a.plus(&s.totals.get()))
    }
    /// How many clients are active, and idle in a transaction.
    pub fn doing(&self) -> [u64; 2] {
        let sum = |i: usize| self.all.iter().fold(0u64, |a, s| a.wrapping_add(s.doing[i].load(Relaxed)));
        // While a client moves from one stripe to another, a sum can be below 0 for a moment.
        [sum(0), sum(1)].map(|n| (n as i64).max(0) as u64)
    }
    pub fn times(&self) -> TimesCounts {
        self.all.iter().fold(Default::default(), |a: TimesCounts, s| a.plus(&s.times.get()))
    }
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
    /// The server said that the session has changed, but not how.
    pub unexplained: AtomicBool,
    /// The TTL of the last cacheable call; 0 = never cacheable so far.
    pub ttl_ms: AtomicU64,
    /// How long it runs on the database lately, in microseconds.
    pub run_us: Avg,
    /// Which part of the lookups in the shared cache found a result lately.
    pub found: Avg,
    /// In the local cache, and in the shared one, which always uses LZ4.
    pub shrink: crate::pack::Shrink,
    pub shrink_shared: crate::pack::Shrink,
    /// Database time, with and without the cache.
    pub recent: Recent,
}

/// How much a pattern or user has done lately: older amounts count less and less. Counters since the start would
/// hide a new query behind those that have run for months.
#[derive(Default)]
pub struct Recent {
    /// The counter at the last tick.
    then: AtomicU64,
    /// Bits of a f64.
    sum: AtomicU64,
    shown: AtomicBool,
}
impl Recent {
    /// `keep`: the part of the older sum that still counts.
    pub fn tick(&self, total: u64, keep: f64) {
        let old = f64::from_bits(self.sum.load(Relaxed));
        let new = total.saturating_sub(self.then.swap(total, Relaxed));
        self.sum.store((old * keep + new as f64).to_bits(), Relaxed);
    }
    fn now(&self, total: u64) -> f64 {
        f64::from_bits(self.sum.load(Relaxed)) + total.saturating_sub(self.then.load(Relaxed)) as f64
    }
}
/// The `n` with the most to do lately. `of` has their counter. Those who were among them count double, so that similar
/// ones do not take turns, which would leave gaps in the metrics.
pub fn busiest<T>(all: impl Iterator<Item = T>, n: usize, of: impl Fn(&T) -> (&Recent, u64)) -> Vec<T> {
    if n == 0 {
        return vec![];
    }
    let rank = |x: &T| {
        let (r, total) = of(x);
        r.now(total) * if r.shown.load(Relaxed) { 2.0 } else { 1.0 }
    };
    let mut v: Vec<(f64, T)> = all.map(|x| (rank(&x), x)).collect();
    v.sort_by(|a, b| b.0.total_cmp(&a.0));
    v.iter().enumerate().for_each(|(i, (_, x))| of(x).0.shown.store(i < n, Relaxed));
    v.truncate(n);
    v.into_iter().map(|x| x.1).collect()
}

/// The TTLs that are tried on samples of the queries.
pub const TTLS_MS: [u64; 4] = [1_000, 10_000, 60_000, 600_000];

impl Digest {
    pub fn new(sql: &[u8], sc: &Scan) -> Self {
        Self::with(sql, sc, sql::shape(sql, sc))
    }
    pub fn with(sql: &[u8], sc: &Scan, shape: Shape) -> Self {
        Self::made(sc.digest(sql), sc.digest_text(sql), shape)
    }
    fn made(id: u64, text: String, shape: Shape) -> Self {
        Digest {
            id,
            id_text: format!("{id:016x}"),
            text,
            shape,
            c: Default::default(),
            last_no: Mutex::new(None),
            last_seen: AtomicU64::new(now_ms()),
            not_cacheable: AtomicU32::new(0),
            unexplained: AtomicBool::new(false),
            ttl_ms: AtomicU64::new(0),
            run_us: Avg::default(),
            found: Avg::starting_at(1.0),
            shrink: Default::default(),
            shrink_shared: Default::default(),
            recent: Default::default(),
        }
    }
    /// Memory, about.
    fn size(&self) -> u64 {
        let names = self.shape.tables.iter().chain(&self.shape.functions).map(|n| n.len() + 40).sum::<usize>();
        (std::mem::size_of::<Self>() + self.text.len() + names + 100) as u64
    }
    pub fn rarely_cacheable(&self) -> bool {
        self.not_cacheable.load(Relaxed) >= 3
    }

    /// What `recent` is about.
    pub fn load_us(&self) -> u64 {
        self.c.backend_us.load(Relaxed) + self.c.saved_us.load(Relaxed)
    }
    pub fn row(&self) -> Row {
        Row {
            id: self.id_text.clone(),
            text: self.text.clone(),
            tables: self.shape.tables.clone(),
            c: self.c.get(),
            ttl_ms: self.ttl_ms.load(Relaxed),
            not_cached: self.last_no.lock().map(|n| n.name()),
        }
    }
}

pub fn name<T: Serialize>(v: &T) -> String {
    serde_json::to_value(v).ok().and_then(|v| v.as_str().map(String::from)).unwrap_or_default()
}

/// One pattern in transportable form.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct Row {
    pub id: String,
    pub text: String,
    pub tables: Vec<String>,
    #[serde(flatten)]
    pub c: Counts,
    #[serde(default)]
    pub ttl_ms: u64,
    /// Why the last uncached call was not cached.
    pub not_cached: Option<String>,
}

impl Row {
    pub fn merge(&mut self, o: &Row) {
        self.c = self.c.plus(&o.c);
        self.ttl_ms = self.ttl_ms.max(o.ttl_ms);
        self.not_cached = self.not_cached.take().or(o.not_cached.clone());
    }
}

impl Counts {
    pub fn hits(&self) -> u64 {
        self.hit_local + self.hit_shared + self.coalesced
    }
    /// Time on the server that the cache avoided, less what refreshes added.
    pub fn net_us(&self) -> i64 {
        self.saved_us as i64 - self.refresh_us as i64
    }
}

/// What a cache with each of the TTLs would hold for one statement: since when, and a hash of the result.
type Tries = [(u64, u32); 4];

pub struct Registry {
    pub digests: DashMap<u64, Arc<Digest>>,
    /// Memory of these, about, and the most.
    held: AtomicU64,
    room: u64,
    pub stripes: Arc<Stripes>,
    /// Client connections now. One counter, because the limit is checked against it.
    pub open: AtomicU64,
    /// With those of other proxies.
    pub peak: crate::usage::Peak,
    tries: Cache<u128, Tries>,
    /// Follow one statement in this many; 0 = none.
    sample: AtomicU64,
}

const MAX_DIGESTS: usize = 20_000;
/// All of the first calls of a pattern are followed.
const SAMPLE_ALL: u64 = 5_000;

impl Registry {
    #[cfg(test)]
    pub fn new(sample: u64) -> Self {
        Self::with_room(sample, 64 << 20)
    }
    /// `room`: memory for the query patterns, in bytes.
    pub fn with_room(sample: u64, room: u64) -> Self {
        Registry {
            digests: DashMap::new(),
            held: AtomicU64::new(0),
            room,
            stripes: Default::default(),
            open: AtomicU64::new(0),
            peak: Default::default(),
            tries: Cache::new(if sample == 0 { 1 } else { 50_000 }),
            sample: AtomicU64::new(sample),
        }
    }

    /// The counters of this thread.
    pub fn t(&self) -> &Stripe {
        self.stripes.mine()
    }

    /// The server ran a query.
    pub fn backend(&self, d: &Digest, us: u64, bytes: u64, error: bool) {
        let t = self.t();
        inc(&d.c.backend_calls);
        add(&d.c.backend_us, us);
        if !error {
            d.run_us.time(us);
        }
        add(&d.c.bytes, bytes);
        inc(&t.backend_calls);
        add(&t.backend_us, us);
        add(&t.backend_errors, error as u64);
    }

    pub fn digest(&self, sql: &[u8], sc: &Scan) -> Arc<Digest> {
        self.digest_by(sql, sc, sql::shape)
    }
    /// `shape`: what understands the dialect.
    pub fn digest_by(&self, sql: &[u8], sc: &Scan, shape: fn(&[u8], &Scan) -> Shape) -> Arc<Digest> {
        self.digest_or(sc.digest(sql), || Digest::with(sql, sc, shape(sql, sc)))
    }
    /// For those who have the text of the pattern.
    pub fn digest_of(&self, text: &str, shape: impl FnOnce() -> Shape) -> Arc<Digest> {
        let id = xxhash_rust::xxh3::xxh3_64(text.as_bytes());
        let short = || text.char_indices().take_while(|c| c.0 < 4096).map(|c| c.1).collect();
        self.digest_or(id, || Digest::made(id, short(), shape()))
    }
    fn digest_or(&self, id: u64, make: impl FnOnce() -> Digest) -> Arc<Digest> {
        if let Some(d) = self.digests.get(&id) {
            return d.clone();
        }
        if self.digests.len() >= MAX_DIGESTS || self.held.load(Relaxed) > self.room {
            // Usually an application that writes unique identifiers. Keep what was used lately.
            let mut ages: Vec<u64> = self.digests.iter().map(|d| d.last_seen.load(Relaxed)).collect();
            let mid = ages.len() / 2;
            let cut = *ages.select_nth_unstable(mid).1;
            self.digests.retain(|_, d| d.last_seen.load(Relaxed) > cut);
            self.held.store(self.digests.iter().map(|d| d.size()).sum(), Relaxed);
        }
        let new = || {
            let d = make();
            add(&self.held, d.size());
            Arc::new(d)
        };
        self.digests.entry(id).or_insert_with(new).clone()
    }

    pub fn set_sample(&self, n: u64) {
        self.sample.store(n, Relaxed);
        self.tries.set_capacity(if n == 0 { 1 } else { 50_000 });
    }
    pub fn sampled(&self, d: &Digest, key: u128) -> bool {
        let n = self.sample.load(Relaxed) as u128;
        n > 0 && (key.is_multiple_of(n) || d.c.sampled.load(Relaxed) < SAMPLE_ALL)
    }

    /// Play a cache with each of the TTLs, to see how many calls it would answer and how many of these answers
    /// would be outdated. `result`: a hash of the result if the server ran the query.
    pub fn sample(&self, d: &Digest, key: u128, result: Option<u64>) {
        self.sample_at(d, key, result, now_ms())
    }
    fn sample_at(&self, d: &Digest, key: u128, result: Option<u64>, now: u64) {
        inc(&d.c.sampled);
        // 0 = unknown.
        let hash = result.map_or(0, |r| (r as u32).max(1));
        let mut t = self.tries.get(&key).unwrap_or_default();
        let mut changed = false;
        for (i, (at, h)) in t.iter_mut().enumerate() {
            if now < *at + TTLS_MS[i] {
                inc(&d.c.would_hit[i]);
                if hash != 0 && *h != 0 {
                    inc(&d.c.checked[i]);
                    add(&d.c.outdated[i], (hash != *h) as u64);
                }
            } else {
                (*at, *h) = (now, hash);
                changed = true;
            }
        }
        if changed {
            self.tries.insert(key, t);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// People write rules with the text that we show them, or with ?.
    #[test]
    fn a_pattern_has_the_id_of_its_queries() {
        let id = |q: &str| {
            let sc = crate::sql::scan(q.as_bytes(), false);
            (sc.digest(q.as_bytes()), sc.digest_text(q.as_bytes()))
        };
        for (q, same) in [
            ("select * from items where id = 7", "SELECT * FROM items  WHERE id = ?"),
            ("select a from t where b = 'x' and c = -1.5", "select a from t where b = ? and c = -?"),
            ("select a from t where b = 5 and c = 'x'", "select a from t where b = ? and c = ?"),
            ("select a from t where b in (1, 2, 3)", "select a from t where b in (?, ?)"),
            ("select a from t limit 10 offset 20", "select a from t limit ? offset ?"),
            ("insert into t values (1, 'a'), (2, 'b')", "insert into t values (?, ?), (?)"),
        ] {
            let (n, text) = id(q);
            assert_eq!(n, id(same).0, "{q}: {text}");
            assert_eq!(n, id(&text).0, "{q}: its own text {text}");
        }
    }

    #[test]
    fn quantiles() {
        let h = Hist::default();
        assert_eq!(h.get().quantile(0.5), None);
        (0..90).for_each(|_| h.record(100));
        (0..10).for_each(|_| h.record(3_000));
        h.record(3_600_000_000);
        let c = h.get();
        assert_eq!(c.count(), 101);
        assert!((0.05..=0.1).contains(&c.quantile(0.5).unwrap()));
        assert!((2.0..=5.0).contains(&c.quantile(0.95).unwrap()));
        assert_eq!(c.quantile(1.0), Some(30_000.0));
    }

    #[test]
    fn counters_from_several_threads() {
        let s = Arc::new(Stripes::default());
        inc(&s.all[1].bytes[2]);
        inc(&s.all[3].bytes[2]);
        let a = s.totals();
        assert_eq!(a.bytes, [0, 0, 2, 0, 0]);
        inc(&s.mine().queries);
        assert_eq!(s.totals().minus(&a).queries, 1);
    }

    #[test]
    fn tries_of_ttls() {
        let q = b"select a from t where id=1";
        let sc = sql::scan(q, true);
        let r = Registry::new(8);
        let d = r.digest(q, &sc);
        // Every 2 s for 40 s; the result changes once, after 20 s.
        for i in 0..20u64 {
            r.sample_at(&d, 1, Some(if i < 10 { 7 } else { 8 }), 1_000_000 + i * 2_000);
        }
        let c = d.c.get();
        assert_eq!((c.sampled, c.would_hit), (20, [0, 16, 19, 19]));
        assert_eq!((c.checked, c.outdated), ([0, 16, 19, 19], [0, 0, 10, 10]));
        assert!(!Registry::new(0).sampled(&d, 8));
    }

    #[test]
    fn patterns_have_limited_memory() {
        let r = Registry::with_room(0, 1 << 20);
        for i in 0..5_000 {
            let q = format!("select {} from t{i}", "a, ".repeat(300) + "b");
            let d = r.digest(q.as_bytes(), &sql::scan(q.as_bytes(), true));
            d.last_seen.store(i, Relaxed);
        }
        let held: u64 = r.digests.iter().map(|d| d.size()).sum();
        assert_eq!(held, r.held.load(Relaxed));
        assert!(held < 1_100_000 && r.digests.len() > 100, "{held} {}", r.digests.len());
        assert!(r.digests.iter().any(|d| d.text.ends_with("t4999")));
    }

    #[test]
    fn new_load_is_noticed() {
        // One has run for months, the other is new and bad.
        let (old, new, idle) = (Recent::default(), Recent::default(), Recent::default());
        old.tick(1_000_000_000_000, 1.0);
        let keep = 0.5f64.powf(10.0 / 600.0);
        let mut n = [1_000_000_000_000, 0, 0];
        for _ in 0..6 * 60 * 24 {
            n[0] += 1_000_000;
            old.tick(n[0], keep);
        }
        let top = |n: [u64; 3], k| -> Vec<usize> {
            busiest([(0, &old), (1, &new), (2, &idle)].into_iter(), k, |x| (x.1, n[x.0])).iter().map(|x| x.0).collect()
        };
        assert_eq!(top(n, 1), [0]);
        let mut ticks = 0;
        while top(n, 1) != [1] {
            n[0] += 1_000_000;
            n[1] += 5_000_000;
            old.tick(n[0], keep);
            new.tick(n[1], keep);
            ticks += 1;
        }
        assert!(ticks < 60, "{ticks} times 10 s");
        assert_eq!(top(n, 2), [1, 0]);
        assert!(top(n, 0).is_empty());
    }
}
