//! Local cache tier and request coalescing.

pub mod fdb;

use crate::policy::{Mins, Policy, Reads};
use crate::sql::Directive;
use crate::stats::{Digest, Stripes, add, inc, now_ms};
use crate::tenants::Tenant;
use arc_swap::ArcSwap;
use bytes::{Bytes, BytesMut};
use dashmap::DashMap;
use quick_cache::OptionsBuilder;
use quick_cache::sync::Cache;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use tokio::sync::{Semaphore, watch};

pub type Key = u128;

/// The state of a session, as far as results depend on it. Shared by all results the session stored.
pub struct Ctx {
    /// Identifies sessions in the same state, which can run each other's queries as they are.
    pub id: u128,
    pub user: String,
    pub db: String,
    pub charset: u16,
    pub caps: u32,
    /// SET statements that bring a fresh session into the state of the original one.
    pub set_log: Vec<String>,
    /// False if a fresh session cannot be brought into that state.
    pub replayable: bool,
    /// Counters of the server group.
    pub stats: Arc<Stripes>,
    /// The user, with limits and counters.
    pub tenant: Arc<Tenant>,
}

/// How to run the query again, for refreshes.
pub struct Spec {
    pub ctx: Arc<Ctx>,
    pub cmd: Cmd,
    pub digest: Arc<Digest>,
    /// The full names of its tables.
    pub tables: Arc<[String]>,
    pub reads: Reads,
    pub directive: Option<Directive>,
    /// When changes of the tables matter.
    pub mins: Mins,
}

pub enum Cmd {
    Query(Bytes),
    /// SQL text and the COM_STMT_EXECUTE payload after the statement id, with parameter types included.
    Stmt {
        sql: Bytes,
        exec: Bytes,
    },
}

/// A copy that uses only as much memory as it is long. What comes from the network is a part of a read buffer of
/// 16 KB or more, and keeps all of it in memory.
pub fn exact(b: &Bytes) -> Bytes {
    Bytes::copy_from_slice(b)
}

impl Cmd {
    pub fn exact(&self) -> Cmd {
        match self {
            Cmd::Query(q) => Cmd::Query(exact(q)),
            Cmd::Stmt { sql, exec } => Cmd::Stmt { sql: exact(sql), exec: exact(exec) },
        }
    }
}

/// What travels to the shared tier: a complete server response and its times.
#[derive(Clone, Serialize, Deserialize)]
pub struct Stored {
    /// Start of the query that produced the result, ms since epoch. Age is counted from here.
    pub created: u64,
    pub expires: u64,
    /// The changes in the database up to this number are in it. See `invalidate`.
    pub pos: u64,
    pub runtime_us: u64,
    /// When a client (not a refresh) last ran the query.
    pub client_run: u64,
    /// Offsets of the two-byte server status in `wire`.
    pub status_at: Vec<u32>,
    /// See `Exec::load`.
    #[serde(skip)]
    pub load: f32,
    /// Compressed if `Entry::packed`.
    #[serde(skip)]
    pub wire: Bytes,
}

pub struct Entry {
    pub key: Key,
    pub s: Stored,
    /// Length of the response before compression; 0 = not compressed.
    raw: u32,
    /// When this proxy got it.
    since: u64,
    /// Shared by the compressed and the uncompressed form.
    pub hits: Arc<AtomicU32>,
    /// `hits` when the quota of the tenant was enforced last.
    seen: AtomicU32,
    pub spec: Arc<Spec>,
    /// The shortest time that this query took lately, with the same values.
    pub best_us: u64,
    /// Not touched by changes up to this number.
    pub checked: AtomicU64,
    /// To be refreshed before it expires, if popular.
    pub wanted: AtomicBool,
    /// To be stored in the shared cache when it has been used more often.
    pub later: AtomicBool,
    /// This proxy ran the query ahead of time: count how often the result was used.
    refreshed: AtomicBool,
    /// Counted as part of the group's memory.
    kept: AtomicBool,
    /// Left the cache for a newer result, not to make room.
    replaced: AtomicBool,
}

/// Every refreshed result ends here, whether it was replaced, evicted, flushed or expired.
impl Drop for Entry {
    fn drop(&mut self) {
        let t = self.spec.ctx.stats.mine();
        if *self.kept.get_mut() {
            t.local_entries.fetch_sub(1, Relaxed);
            t.local_bytes.fetch_sub(self.weight(), Relaxed);
            let u = self.spec.ctx.tenant.u();
            u.local_entries.fetch_sub(1, Relaxed);
            u.local_bytes.fetch_sub(self.weight(), Relaxed);
            if self.packed() {
                t.local_packed.fetch_sub(1, Relaxed);
                t.local_saved.fetch_sub((self.len() - self.s.wire.len()) as u64, Relaxed);
            }
        }
        let refresh = *self.refreshed.get_mut();
        // Not if it lives on in another form.
        if *self.kept.get_mut() && Arc::strong_count(&self.hits) == 1 {
            self.spec.ctx.stats.trace.add(self.key, || crate::trace::Event::Ended {
                key: self.key,
                why: match () {
                    _ if self.replaced.load(Relaxed) => "replaced",
                    _ if self.s.expires <= now_ms() => "expired",
                    _ => "removed",
                },
                hits: self.hits.load(Relaxed),
                refresh,
                age_ms: now_ms().saturating_sub(self.s.created),
            });
        }
        if !refresh {
            return;
        }
        let (c, hits, us) = (&self.spec.digest.c, self.hits.load(Relaxed) as u64, self.s.runtime_us);
        if hits > 0 {
            inc(&t.refresh_used);
            inc(&c.refresh_used);
            add(&t.refresh_used_us, us);
            add(&c.refresh_used_us, us);
            add(&t.refresh_hits, hits);
            add(&c.refresh_hits, hits);
        } else {
            inc(&t.refresh_unused);
            inc(&c.refresh_unused);
            add(&t.refresh_unused_us, us);
            add(&c.refresh_unused_us, us);
        }
    }
}

const STATUS_IN_TRANS: u16 = 0x0001;
const STATUS_AUTOCOMMIT: u16 = 0x0002;
const STATUS_IN_TRANS_RO: u16 = 0x2000;
pub const STATUS_SESSION: u16 = STATUS_IN_TRANS | STATUS_AUTOCOMMIT | STATUS_IN_TRANS_RO;

impl Entry {
    pub fn new(key: Key, s: Stored, spec: Arc<Spec>) -> Arc<Self> {
        Self::make(key, s, spec, None)
    }
    pub fn refreshed(key: Key, s: Stored, spec: Arc<Spec>, best_us: u64) -> Arc<Self> {
        Self::make(key, s, spec, Some(best_us))
    }
    fn make(key: Key, mut s: Stored, spec: Arc<Spec>, refreshed: Option<u64>) -> Arc<Self> {
        s.wire = exact(&s.wire);
        s.status_at.shrink_to_fit();
        Arc::new(Entry {
            key,
            checked: AtomicU64::new(s.pos),
            best_us: refreshed.unwrap_or(s.runtime_us),
            s,
            raw: 0,
            since: now_ms(),
            hits: Default::default(),
            seen: AtomicU32::new(0),
            spec,
            wanted: AtomicBool::new(false),
            later: AtomicBool::new(false),
            refreshed: AtomicBool::new(refreshed.is_some()),
            kept: AtomicBool::new(false),
            replaced: AtomicBool::new(false),
        })
    }
    /// The same result in another form, which takes its place.
    pub fn with(&self, wire: Bytes, raw: u32) -> Arc<Self> {
        Arc::new(Entry {
            key: self.key,
            s: Stored { wire, ..self.s.clone() },
            raw,
            since: self.since,
            hits: self.hits.clone(),
            seen: AtomicU32::new(self.seen.load(Relaxed)),
            spec: self.spec.clone(),
            best_us: self.best_us,
            checked: AtomicU64::new(self.checked.load(Relaxed)),
            wanted: AtomicBool::new(self.wanted.load(Relaxed)),
            // Only one of them counts, and only one is stored.
            later: AtomicBool::new(self.later.swap(false, Relaxed)),
            refreshed: AtomicBool::new(self.refreshed.swap(false, Relaxed)),
            kept: AtomicBool::new(false),
            replaced: AtomicBool::new(false),
        })
    }
    pub fn is_refresh(&self) -> bool {
        self.refreshed.load(Relaxed)
    }
    pub fn packed(&self) -> bool {
        self.raw > 0
    }
    /// Length of the response.
    pub fn len(&self) -> usize {
        if self.packed() { self.raw as usize } else { self.s.wire.len() }
    }
    /// The response as it came from the server.
    pub fn plain(&self) -> Bytes {
        if !self.packed() {
            return self.s.wire.clone();
        }
        let start = std::time::Instant::now();
        let b = crate::pack::unpack(&self.s.wire, self.len());
        let t = self.spec.ctx.stats.mine();
        inc(&t.unpacked);
        add(&t.unpack_ns, start.elapsed().as_nanos() as u64);
        b.into()
    }
    /// At least this many times per second, on average.
    pub fn used_often(&self, per_second: f64) -> bool {
        let n = self.hits.load(Relaxed) as f64;
        // Not at once: with a single use after a millisecond, the average would say little.
        n >= per_second.max(2.0) && n * 1000.0 >= per_second * now_ms().saturating_sub(self.since) as f64
    }
    /// How often it is asked for. Since it came, but for at least a second, since a short time says little.
    pub fn per_second(&self) -> f64 {
        self.hits.load(Relaxed) as f64 * 1000.0 / now_ms().saturating_sub(self.since).max(1000) as f64
    }
    /// About to go into the local tier.
    fn keep(&self) {
        if !self.kept.swap(true, Relaxed) {
            let t = self.spec.ctx.stats.mine();
            inc(&t.local_entries);
            add(&t.local_bytes, self.weight());
            let u = self.spec.ctx.tenant.u();
            inc(&u.local_entries);
            add(&u.local_bytes, self.weight());
            if self.packed() {
                inc(&t.local_packed);
                add(&t.local_saved, (self.len() - self.s.wire.len()) as u64);
            }
        }
    }
    pub fn used_since_last_look(&self) -> bool {
        let h = self.hits.load(Relaxed);
        self.seen.swap(h, Relaxed) != h
    }
    pub fn weight(&self) -> u64 {
        // Measured: the entry, its spec, the refresh list and the allocator take about 1000 bytes besides the payload.
        self.s.wire.len() as u64
            + 1000
            + match &self.spec.cmd {
                Cmd::Query(q) => q.len() as u64,
                Cmd::Stmt { sql, exec } => (sql.len() + exec.len()) as u64,
            }
    }

    pub fn flushed(&self, p: &Policy) -> bool {
        p.flushed_at(&self.spec.digest.id_text, &self.spec.tables) >= self.s.created
    }

    /// The response with the transaction flags of the receiving session.
    pub fn wire_for(&self, status: u16) -> Bytes {
        let want = status & STATUS_SESSION;
        let wire = self.plain();
        let get = |at: u32| u16::from_le_bytes([wire[at as usize], wire[at as usize + 1]]);
        if self.s.status_at.iter().all(|&at| get(at) & STATUS_SESSION == want) {
            return wire;
        }
        // Without a copy if nobody else has it, as after decompression.
        let mut b = BytesMut::from(wire);
        for &at in &self.s.status_at {
            let v = u16::from_le_bytes([b[at as usize], b[at as usize + 1]]);
            let v = (v & !STATUS_SESSION) | want;
            b[at as usize..at as usize + 2].copy_from_slice(&v.to_le_bytes());
        }
        b.freeze()
    }
}

#[derive(Clone)]
pub struct Weigh;
impl quick_cache::Weighter<Key, Arc<Entry>> for Weigh {
    fn weight(&self, _: &Key, e: &Arc<Entry>) -> u64 {
        e.weight()
    }
}

/// Remembers for a while which valid results were evicted: a sign that the local tier is too small.
/// One word per slot: part of the key, and the time the result would have expired, in seconds.
#[derive(Clone)]
pub struct Evictions {
    slots: Arc<[AtomicU64]>,
}

impl Evictions {
    fn new(size: u64) -> Self {
        let n = (size / 4000).clamp(1 << 10, 1 << 20).next_power_of_two();
        Evictions { slots: (0..n).map(|_| AtomicU64::new(0)).collect() }
    }
    fn slot(&self, key: Key) -> &AtomicU64 {
        &self.slots[(key as usize) & (self.slots.len() - 1)]
    }
    fn tag(key: Key) -> u64 {
        (key >> 96) as u64
    }
    fn note(&self, e: &Entry) {
        if e.s.expires > now_ms() && !e.replaced.load(Relaxed) {
            inc(&e.spec.ctx.stats.mine().evicted);
            inc(&e.spec.ctx.tenant.u().evicted);
            self.slot(e.key).store(Self::tag(e.key) << 32 | (e.s.expires / 1000) & 0xffff_ffff, Relaxed);
        }
    }
    /// Would the result still be there with a larger cache?
    pub fn early(&self, key: Key) -> bool {
        let s = self.slot(key);
        let v = s.load(Relaxed);
        let found = v >> 32 == Self::tag(key) && v & 0xffff_ffff > now_ms() / 1000;
        if found {
            s.store(0, Relaxed);
        }
        found
    }
}

impl quick_cache::Lifecycle<Key, Arc<Entry>> for Evictions {
    // Handled after the lock is released.
    type RequestState = Vec<Arc<Entry>>;
    fn begin_request(&self) -> Self::RequestState {
        Vec::new()
    }
    fn on_evict(&self, state: &mut Self::RequestState, _: Key, e: Arc<Entry>) {
        state.push(e);
    }
    fn end_request(&self, state: Self::RequestState) {
        state.iter().for_each(|e| self.note(e));
    }
}

type Map = Cache<Key, Arc<Entry>, Weigh, quick_cache::DefaultHashBuilder, Evictions>;

pub struct Local {
    map: ArcSwap<Map>,
    /// The largest result that will be stored.
    max_result: u64,
    /// Nearly full.
    pub tight: AtomicBool,
    pub evictions: Evictions,
    /// Statements that turned out not to be cacheable (too large, with warnings): until when to skip.
    pub skip: Cache<Key, u64>,
    pub flights: Flights,
}

impl Local {
    pub fn new(size: u64, max_result: u64) -> Self {
        let evictions = Evictions::new(size);
        Local {
            map: ArcSwap::from_pointee(Self::make(size, max_result, &evictions)),
            max_result,
            tight: AtomicBool::new(false),
            evictions,
            skip: Cache::new(20_000),
            flights: Flights::default(),
        }
    }
    /// The cache is divided into parts with their own locks. A result must fit into one part, together with others.
    fn parts(size: u64, max_result: u64) -> u32 {
        let cpus = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
        (size / (4 * max_result.max(1))).clamp(1, 4 * cpus).ilog2()
    }
    fn make(size: u64, max_result: u64, evictions: &Evictions) -> Map {
        let opt = OptionsBuilder::new()
            .estimated_items_capacity((size / 2000).clamp(1000, 50_000_000) as usize)
            .weight_capacity(size)
            .shards(1 << Self::parts(size, max_result))
            .build()
            .expect("all required options are set");
        Cache::with_options(opt, Weigh, Default::default(), evictions.clone())
    }
    /// Another size, while in use.
    pub fn resize(&self, size: u64) {
        let old = self.map.load_full();
        if old.capacity() == size {
            return;
        }
        if Self::parts(old.capacity(), self.max_result) == Self::parts(size, self.max_result) {
            return old.set_capacity(size);
        }
        let new = Arc::new(Self::make(size, self.max_result, &self.evictions));
        self.map.store(new.clone());
        for (k, e) in old.iter().filter(|(k, _)| new.peek(k).is_none()) {
            new.insert(k, e);
        }
    }
    pub fn get(&self, key: &Key) -> Option<Arc<Entry>> {
        self.map.load().get(key)
    }
    pub fn peek(&self, key: &Key) -> Option<Arc<Entry>> {
        self.map.load().peek(key)
    }
    pub fn all(&self) -> Vec<Arc<Entry>> {
        self.map.load().iter().map(|(_, e)| e).collect()
    }
    pub fn retain(&self, f: impl Fn(&Entry) -> bool) {
        self.map.load().retain(|_, e| f(e));
    }
    pub fn remove(&self, key: &Key, created: u64) -> Option<Arc<Entry>> {
        self.map.load().remove_if(key, |x| x.s.created == created).map(|x| x.1)
    }
    /// See whether more than this part is in use.
    pub fn measure(&self, part: f64) {
        let m = self.map.load();
        self.tight.store(m.weight() as f64 > m.capacity() as f64 * part, Relaxed);
    }
    pub fn capacity(&self) -> u64 {
        self.map.load().capacity()
    }
    pub fn insert(&self, e: &Arc<Entry>) {
        e.keep();
        // The cache calls on_evict for replaced results too.
        if let Some(old) = self.peek(&e.key) {
            old.replaced.store(true, Relaxed);
        }
        self.map.load().insert(e.key, e.clone());
        e.spec.ctx.tenant.trim(self, e);
    }
    /// Remove a result before its time.
    pub fn make_room(&self, key: &Key, created: u64) {
        if let Some(e) = self.remove(key, created) {
            self.evictions.note(&e);
        }
    }
    pub fn skipped(&self, key: Key, now: u64) -> bool {
        !self.skip.is_empty() && self.skip.get(&key).is_some_and(|t| t > now)
    }
}

/// Result of the one execution that several clients wait for.
#[derive(Clone)]
pub enum Outcome {
    Pending,
    Done(Arc<Entry>),
    /// The server answered with an error; everyone gets it.
    Error(Bytes),
    /// The result cannot be shared; run your own.
    NotShareable,
    /// The execution did not finish. One of the waiters should take over.
    Abandoned,
}

#[derive(Default)]
pub struct Flights(DashMap<Key, Waiting>);

#[derive(Clone)]
pub struct Waiting {
    pub rx: watch::Receiver<Outcome>,
    /// Limits how many clients run the query at the same time if they cannot share a result.
    pub gate: Arc<Semaphore>,
}

pub enum Join<'a> {
    Leader(Flight<'a>),
    Follower(Waiting),
}

/// Held by whoever runs the query. Dropping it without a result wakes the waiters.
pub struct Flight<'a> {
    flights: &'a Flights,
    key: Key,
    tx: watch::Sender<Outcome>,
    finished: bool,
}

impl Flights {
    /// `limit`: see `Waiting::gate`, 0 = none.
    pub fn join(&self, key: Key, limit: usize) -> Join<'_> {
        match self.0.entry(key) {
            dashmap::Entry::Occupied(e) => Join::Follower(e.get().clone()),
            dashmap::Entry::Vacant(v) => {
                let (tx, rx) = watch::channel(Outcome::Pending);
                let n = if limit == 0 { Semaphore::MAX_PERMITS } else { limit };
                v.insert(Waiting { rx, gate: Arc::new(Semaphore::new(n)) });
                Join::Leader(Flight { flights: self, key, tx, finished: false })
            }
        }
    }
    pub fn len(&self) -> usize {
        self.0.len()
    }
}

impl Flight<'_> {
    pub fn finish(mut self, o: Outcome) {
        self.done(o);
    }
    fn done(&mut self, o: Outcome) {
        if !self.finished {
            self.finished = true;
            // Remove first: a client arriving now must not join a finished flight.
            self.flights.0.remove(&self.key);
            self.tx.send_replace(o);
        }
    }
}
impl Drop for Flight<'_> {
    fn drop(&mut self) {
        self.done(Outcome::Abandoned);
    }
}

pub async fn wait(mut rx: watch::Receiver<Outcome>) -> Outcome {
    match rx.wait_for(|o| !matches!(o, Outcome::Pending)).await {
        Ok(o) => o.clone(),
        Err(_) => Outcome::Abandoned,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn largest_results_fit() {
        for (size, max) in [(64 << 20, 4 << 20), (256 << 20, 4 << 20), (256 << 20, 8 << 20), (4 << 30, 8 << 20)] {
            let l = Local::new(size, max);
            assert!(l.map.load().shard_capacity() >= 4 * max, "{size} {max}");
            assert!(l.capacity() >= size);
        }
        // Smaller than one result: still works.
        assert_eq!(Local::new(1 << 20, 4 << 20).map.load().num_shards(), 1);
    }

    #[test]
    fn memory_and_evictions_are_counted() {
        let reg = crate::stats::Registry::new(0);
        let sql = Bytes::from_static(b"select 1");
        let stats = reg.stripes.clone();
        let ctx = Ctx {
            id: 1,
            user: String::new(),
            db: String::new(),
            charset: 45,
            caps: 0,
            set_log: vec![],
            replayable: true,
            stats: stats.clone(),
            tenant: crate::tenants::Tenants::default().seat("a").unwrap().0.clone(),
        };
        let digest = reg.digest(&sql, &crate::sql::scan(&sql, false));
        let spec = Arc::new(Spec {
            ctx: Arc::new(ctx),
            cmd: Cmd::Query(sql),
            digest,
            tables: vec![].into(),
            reads: Default::default(),
            directive: None,
            mins: Mins { each: Arc::new([]), least: 0, unknown: false },
        });
        let l = Local::new(1 << 20, 100 << 10);
        let put = |k: u128| {
            let s = Stored {
                pos: 0,
                created: now_ms(),
                expires: now_ms() + 60_000,
                wire: vec![0; 10_000].into(),
                runtime_us: 1,
                client_run: now_ms(),
                status_at: vec![],
                load: 0.0,
            };
            l.insert(&Entry::new(k, s, spec.clone()));
        };
        // A newer result in place of an older one is no lack of space.
        (0..5).for_each(|_| put(1));
        let t = stats.totals();
        assert_eq!((t.evicted, t.local_entries, t.local_bytes), (0, 1, l.map.load().weight()));
        assert!(!l.evictions.early(1));
        (2..300).for_each(put);
        let t = stats.totals();
        assert_eq!((t.local_entries, t.local_bytes), (l.map.load().len() as u64, l.map.load().weight()));
        assert_eq!(t.evicted, 299 - t.local_entries);
        // Another size, with more or fewer parts: what fits stays.
        let before = t.local_entries;
        l.resize(64 << 20);
        assert!(l.map.load().num_shards() > 1 && l.all().len() as u64 == before);
        assert_eq!((stats.totals().local_entries, l.capacity()), (before, 64 << 20));
        (300..600).for_each(put);
        assert_eq!(stats.totals().local_entries, before + 300);
        l.resize(1 << 20);
        let t = stats.totals();
        assert_eq!((t.local_entries, t.local_bytes), (l.map.load().len() as u64, l.map.load().weight()));
        assert!(t.local_bytes > 900_000 && t.local_bytes <= 1 << 20, "{}", t.local_bytes);
        drop(l);
        assert_eq!(stats.totals().local_bytes, 0);
    }
}
