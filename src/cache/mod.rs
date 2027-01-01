//! Local cache tier and request coalescing.

pub mod cluster_file;
pub mod fdb;
pub mod room;

use crate::keys::Pin;
use crate::policy::{Mins, Policy, Reads};
use crate::sql::Hints;
use crate::stats::{Digest, Stripes, add, inc, now_ms};
use crate::tenants::Tenant;
use arc_swap::ArcSwap;
use bytes::Bytes;
use dashmap::DashMap;
use quick_cache::sync::Cache;
use room::{Keyed, Room, mix};
use serde::{Deserialize, Serialize};
use std::borrow::Cow;
use std::hash::{DefaultHasher, Hash, Hasher};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicU32, AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, OnceLock, Weak};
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

impl PartialEq for Ctx {
    fn eq(&self, o: &Self) -> bool {
        (self.id, &self.user, &self.db, self.charset, self.caps, &self.set_log, self.replayable)
            == (o.id, &o.user, &o.db, o.charset, o.caps, &o.set_log, o.replayable)
            && Arc::ptr_eq(&self.stats, &o.stats)
            && Arc::ptr_eq(&self.tenant, &o.tenant)
    }
}
impl Hash for Ctx {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (self.id, Arc::as_ptr(&self.tenant)).hash(h);
    }
}

/// How to run a query again, for refreshes, except for its text. Shared by all results that have it in common.
pub struct Spec {
    pub ctx: Arc<Ctx>,
    pub digest: Arc<Digest>,
    pub reads: Reads,
    pub hints: Hints,
    /// When changes of the tables matter.
    pub mins: Mins,
}
impl PartialEq for Spec {
    fn eq(&self, o: &Self) -> bool {
        Arc::ptr_eq(&self.ctx, &o.ctx)
            && Arc::ptr_eq(&self.digest, &o.digest)
            && (&self.reads, &self.hints, &self.mins) == (&o.reads, &o.hints, &o.mins)
    }
}
impl Hash for Spec {
    fn hash<H: Hasher>(&self, h: &mut H) {
        (Arc::as_ptr(&self.ctx), Arc::as_ptr(&self.digest), &self.reads, &self.hints, &self.mins).hash(h);
    }
}
impl Spec {
    /// The full names of its tables.
    pub fn tables(&self) -> &[String] {
        &self.reads.tables
    }
}

/// Things that are often the same are kept once, as long as somebody has them.
pub struct Same<T> {
    all: DashMap<u64, Weak<T>>,
    /// Look for those that nobody has any more when there are so many.
    clean: AtomicUsize,
}
impl<T> Default for Same<T> {
    fn default() -> Self {
        Same { all: DashMap::new(), clean: AtomicUsize::new(1000) }
    }
}
impl<T: PartialEq + Hash> Same<T> {
    pub fn get(&self, x: T) -> Arc<T> {
        let mut h = DefaultHasher::new();
        x.hash(&mut h);
        let new = match self.all.entry(h.finish()) {
            dashmap::Entry::Occupied(mut e) => {
                if let Some(old) = e.get().upgrade().filter(|o| **o == x) {
                    return old;
                }
                let new = Arc::new(x);
                e.insert(Arc::downgrade(&new));
                new
            }
            dashmap::Entry::Vacant(v) => {
                let new = Arc::new(x);
                v.insert(Arc::downgrade(&new));
                new
            }
        };
        if self.all.len() > self.clean.load(Relaxed) {
            self.all.retain(|_, w| w.strong_count() > 0);
            self.clean.store(2 * self.all.len() + 1000, Relaxed);
        }
        new
    }
}

/// A copy that uses only as much memory as it is long. What comes from the network is a part of a read buffer of
/// 16 KB or more, and keeps all of it in memory.
pub fn exact(b: &Bytes) -> Bytes {
    Bytes::copy_from_slice(b)
}

/// The text of a query.
#[derive(Clone, Debug, PartialEq)]
pub enum Cmd {
    Query(Bytes),
    /// SQL text and the COM_STMT_EXECUTE payload after the statement id, with parameter types included.
    Stmt {
        sql: Bytes,
        exec: Bytes,
    },
}

/// When and how a result came to be.
#[derive(Clone, Copy, Debug, Default, Serialize, Deserialize)]
pub struct Times {
    /// Start of the query that produced the result, ms since epoch. Age is counted from here.
    pub created: u64,
    pub expires: u64,
    /// The changes in the database up to this number are in it. See `invalidate`.
    pub pos: u64,
    pub runtime_us: u64,
    /// When a client (not a refresh) last ran the query.
    pub client_run: u64,
}

/// What travels to the shared tier: a complete server response and its times.
#[derive(Clone, Serialize, Deserialize)]
pub struct Stored {
    pub times: Times,
    /// Offsets of the two-byte server status in `wire`.
    pub status_at: Vec<u32>,
    /// See `Exec::load`.
    #[serde(skip)]
    pub load: f32,
    #[serde(skip)]
    pub wire: Bytes,
}
impl Stored {
    /// Does it speak of warnings? Only MySQL has places for a status.
    pub fn warned(&self, caps: u32) -> bool {
        crate::mysql::warnings::count(&self.wire, self.status_at.last().copied(), caps) > 0
    }
}
impl std::ops::Deref for Stored {
    type Target = Times;
    fn deref(&self) -> &Times {
        &self.times
    }
}

/// A result in memory. There can be millions of them, most of them small: a test limits what each takes.
pub struct Entry {
    pub key: Key,
    pub s: Times,
    /// Changes of the data up to this number do not touch it.
    pub checked: AtomicU64,
    pub spec: Arc<Spec>,
    /// Its status offsets, the text of the query, and the response: one piece of memory instead of four.
    data: Box<[u8]>,
    /// The shortest time that this query took lately, with the same values.
    pub best_us: u64,
    /// Set if there is a compressed and an uncompressed form: the uses of both.
    both: OnceLock<Arc<AtomicU32>>,
    hits: AtomicU32,
    /// Hits when the quota of the tenant was enforced last.
    seen: AtomicU32,
    /// When this proxy got it, in ms after `created`.
    since: u32,
    /// Length of the response before compression; 0 = not compressed.
    raw: u32,
    pub load: f32,
    /// Lengths in `data`. For a query without parameters, `exec` is `NO_EXEC`.
    sql: u32,
    exec: u32,
    marks: u8,
    flags: AtomicU8,
}
const NO_EXEC: u32 = u32::MAX;
/// Memory for each result besides `data`, measured in a full cache: the entry 160, its places in the cache, in the list
/// for refreshes and among those that had to leave 120.
const EACH: usize = 280;

/// To be refreshed before it expires, if popular.
const WANTED: u8 = 1;
/// This proxy ran the query ahead of time: count how often the result was used.
const REFRESHED: u8 = 2;
/// Counted as part of the group's memory.
const KEPT: u8 = 4;
/// Left the cache for a newer result, not to make room.
const REPLACED: u8 = 8;
/// The response speaks of warnings.
const WARNED: u8 = 16;

impl Keyed for Entry {
    fn key(&self) -> Key {
        self.key
    }
    fn data(&self) -> &[u8] {
        &self.data
    }
    fn move_data(&mut self) {
        self.data = self.data.clone();
    }
}

/// How much memory the allocator uses for so many bytes: it has four sizes between one power of two and the next.
pub fn allocated(n: usize) -> usize {
    if n <= 128 { n.next_multiple_of(16) } else { n.next_multiple_of(1 << ((n - 1).ilog2() - 2)) }
}

/// Every refreshed result ends here, whether it was replaced, evicted, flushed or expired.
impl Drop for Entry {
    fn drop(&mut self) {
        let t = self.spec.ctx.stats.mine();
        let (kept, refresh, hits) = (self.is(KEPT), self.is(REFRESHED), self.hits());
        if kept {
            t.local_entries.fetch_sub(1, Relaxed);
            t.local_bytes.fetch_sub(self.weight(), Relaxed);
            let u = self.spec.ctx.tenant.u();
            u.local_entries.fetch_sub(1, Relaxed);
            u.local_bytes.fetch_sub(self.weight(), Relaxed);
            if self.packed() {
                t.local_packed.fetch_sub(1, Relaxed);
                t.local_saved.fetch_sub((self.len() - self.kept_wire().len()) as u64, Relaxed);
            }
        }
        // Not if it lives on in another form.
        if kept && self.both.get().is_none_or(|b| Arc::strong_count(b) == 1) {
            self.spec.ctx.stats.trace.add(self.key, || crate::trace::Event::Ended {
                key: self.key,
                why: match () {
                    _ if self.is(REPLACED) => "replaced",
                    _ if self.s.expires <= now_ms() => "expired",
                    _ => "removed",
                },
                hits,
                refresh,
                age_ms: now_ms().saturating_sub(self.s.created),
            });
        }
        if !refresh {
            return;
        }
        let (c, hits, us) = (&self.spec.digest.c, hits as u64, self.s.runtime_us);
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

/// Put the transaction flags of a session into a response, at this place.
pub fn set_status(wire: &mut [u8], at: usize, status: u16) {
    let v = u16::from_le_bytes([wire[at], wire[at + 1]]);
    let v = (v & !STATUS_SESSION) | (status & STATUS_SESSION);
    wire[at..at + 2].copy_from_slice(&v.to_le_bytes());
}

impl Entry {
    pub fn new(key: Key, s: &Stored, spec: Arc<Spec>, cmd: &Cmd) -> Arc<Self> {
        Self::make(key, s, spec, cmd, None)
    }
    pub fn refreshed(key: Key, s: &Stored, spec: Arc<Spec>, cmd: &Cmd, best_us: u64) -> Arc<Self> {
        Self::make(key, s, spec, cmd, Some(best_us))
    }
    fn make(key: Key, s: &Stored, spec: Arc<Spec>, cmd: &Cmd, refreshed: Option<u64>) -> Arc<Self> {
        let (sql, exec) = match cmd {
            Cmd::Query(q) => (q, None),
            Cmd::Stmt { sql, exec } => (sql, Some(exec)),
        };
        let mut flags = if refreshed.is_some() { REFRESHED } else { 0 };
        if s.warned(spec.ctx.caps) {
            flags |= WARNED;
        }
        let marks: Vec<u8> = s.status_at.iter().flat_map(|a| a.to_le_bytes()).collect();
        // A copy: what comes from the network is a part of a read buffer of 16 KB or more, and keeps all of it in memory.
        let data = [&marks[..], sql, exec.map_or(&[], |e| &e[..]), &s.wire].concat().into_boxed_slice();
        Arc::new(Entry {
            key,
            s: s.times,
            checked: AtomicU64::new(s.pos),
            spec,
            data,
            best_us: refreshed.unwrap_or(s.runtime_us),
            both: OnceLock::new(),
            hits: AtomicU32::new(0),
            seen: AtomicU32::new(0),
            since: now_ms().saturating_sub(s.created).try_into().unwrap_or(u32::MAX),
            raw: 0,
            load: s.load,
            sql: sql.len() as u32,
            exec: exec.map_or(NO_EXEC, |e| e.len() as u32),
            // One result set has one or two.
            marks: s.status_at.len().try_into().expect("a few"),
            flags: AtomicU8::new(flags),
        })
    }
    /// The same result in another form, which takes its place.
    pub fn with(&self, wire: &[u8], raw: u32) -> Arc<Self> {
        let both = self.both.get_or_init(Default::default).clone();
        // Only one of them counts as refreshed.
        let flags = self.flags.fetch_and(!REFRESHED, Relaxed) & (WANTED | REFRESHED | WARNED);
        Arc::new(Entry {
            data: [&self.data[..self.head()], wire].concat().into_boxed_slice(),
            raw,
            both: OnceLock::from(both),
            hits: AtomicU32::new(self.hits.load(Relaxed)),
            seen: AtomicU32::new(self.seen.load(Relaxed)),
            checked: AtomicU64::new(self.checked.load(Relaxed)),
            flags: AtomicU8::new(flags),
            spec: self.spec.clone(),
            ..*self
        })
    }
    fn is(&self, flag: u8) -> bool {
        self.flags.load(Relaxed) & flag != 0
    }
    /// Returns what it was.
    fn set(&self, flag: u8, on: bool) -> bool {
        let old = if on { self.flags.fetch_or(flag, Relaxed) } else { self.flags.fetch_and(!flag, Relaxed) };
        old & flag != 0
    }
    pub fn is_refresh(&self) -> bool {
        self.is(REFRESHED)
    }
    pub fn warned(&self) -> bool {
        self.is(WARNED)
    }
    pub fn wanted(&self) -> bool {
        self.is(WANTED)
    }
    pub fn want(&self, on: bool) {
        self.set(WANTED, on);
    }
    /// It was used.
    pub fn hit(&self) {
        self.both.get().map_or(&self.hits, |b| b).fetch_add(1, Relaxed);
    }
    pub fn hits(&self) -> u32 {
        self.hits.load(Relaxed) + self.both.get().map_or(0, |b| b.load(Relaxed))
    }
    pub fn packed(&self) -> bool {
        self.raw > 0
    }
    /// What is in `data` before the response.
    fn head(&self) -> usize {
        let exec = if self.exec == NO_EXEC { 0 } else { self.exec as usize };
        4 * self.marks as usize + self.sql as usize + exec
    }
    /// The response as it is in memory, maybe compressed.
    pub fn kept_wire(&self) -> &[u8] {
        &self.data[self.head()..]
    }
    /// The query, if it is about single rows or documents.
    pub fn pin(&self) -> Option<Pin<'_>> {
        let (sql, rest) = self.data[4 * self.marks as usize..].split_at(self.sql as usize);
        let exec = (self.exec != NO_EXEC).then(|| &rest[..self.exec as usize]);
        self.spec.digest.shape.pinned.then_some(Pin { sql, exec, set: &self.spec.ctx.set_log })
    }
    /// To run it again.
    pub fn cmd(&self) -> Cmd {
        let (sql, rest) = self.data[4 * self.marks as usize..].split_at(self.sql as usize);
        let sql = Bytes::copy_from_slice(sql);
        match self.exec {
            NO_EXEC => Cmd::Query(sql),
            n => Cmd::Stmt { sql, exec: Bytes::copy_from_slice(&rest[..n as usize]) },
        }
    }
    /// Length of the response.
    pub fn len(&self) -> usize {
        if self.packed() { self.raw as usize } else { self.kept_wire().len() }
    }
    /// The response as it came from the server.
    pub fn plain(&self) -> Cow<'_, [u8]> {
        if !self.packed() {
            return self.kept_wire().into();
        }
        let start = std::time::Instant::now();
        let b = crate::pack::unpack(self.kept_wire(), self.len());
        let t = self.spec.ctx.stats.mine();
        inc(&t.unpacked);
        add(&t.unpack_ns, start.elapsed().as_nanos() as u64);
        b.into()
    }
    fn age_here(&self) -> u64 {
        now_ms().saturating_sub(self.s.created + self.since as u64)
    }
    /// At least this many times per second, on average.
    pub fn used_often(&self, per_second: f64) -> bool {
        let n = self.hits() as f64;
        // Not at once: with a single use after a millisecond, the average would say little.
        n >= per_second.max(2.0) && n * 1000.0 >= per_second * self.age_here() as f64
    }
    /// How often it is asked for. Since it came, but for at least a second, since a short time says little.
    pub fn per_second(&self) -> f64 {
        self.hits() as f64 * 1000.0 / self.age_here().max(1000) as f64
    }
    /// About to go into the local tier.
    fn keep(&self) {
        if !self.set(KEPT, true) {
            let t = self.spec.ctx.stats.mine();
            inc(&t.local_entries);
            add(&t.local_bytes, self.weight());
            let u = self.spec.ctx.tenant.u();
            inc(&u.local_entries);
            add(&u.local_bytes, self.weight());
            if self.packed() {
                inc(&t.local_packed);
                add(&t.local_saved, (self.len() - self.kept_wire().len()) as u64);
            }
        }
    }
    pub fn used_since_last_look(&self) -> bool {
        let h = self.hits();
        self.seen.swap(h, Relaxed) != h
    }
    pub fn weight(&self) -> u64 {
        (allocated(self.data.len()) + EACH) as u64
    }

    pub fn flushed(&self, p: &Policy) -> bool {
        p.flushed_at(&self.spec.digest.id_text, self.spec.tables()) >= self.s.created
    }

    /// The response with the transaction flags of the receiving session.
    pub fn wire_for(&self, status: u16) -> Cow<'_, [u8]> {
        let want = status & STATUS_SESSION;
        let mut wire = self.plain();
        for at in self.data[..4 * self.marks as usize].as_chunks().0 {
            let at = u32::from_le_bytes(*at) as usize;
            let v = u16::from_le_bytes([wire[at], wire[at + 1]]);
            if v & STATUS_SESSION != want {
                set_status(wire.to_mut(), at, status);
            }
        }
        wire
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
        if e.s.expires > now_ms() && !e.is(REPLACED) {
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

pub struct Local {
    map: ArcSwap<Room<Entry>>,
    /// Memory set aside for it, and the part of this for results (bits of a f64): the rest is overhead of the process.
    size: AtomicU64,
    part: AtomicU64,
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
            map: ArcSwap::from_pointee(Room::new(size, Self::parts_for(size, max_result))),
            size: AtomicU64::new(size),
            part: AtomicU64::new(1f64.to_bits()),
            max_result,
            tight: AtomicBool::new(false),
            evictions,
            skip: Cache::new(20_000),
            flights: Flights::default(),
        }
    }
    /// The cache is divided into parts with their own locks.
    fn parts_for(size: u64, max_result: u64) -> u32 {
        room::parts(size, max_result, 4)
    }
    /// Another size, while in use.
    pub fn resize(&self, size: u64) {
        self.size.store(size, Relaxed);
        let parts = Self::parts_for(size, self.max_result);
        let size = (size as f64 * f64::from_bits(self.part.load(Relaxed))) as u64;
        let old = self.map.load_full();
        if old.parts() == parts {
            if old.capacity() / parts as u64 == size / parts as u64 {
                return;
            }
            return old.set_capacity(size).iter().for_each(|e| self.evictions.note(e));
        }
        let new = Arc::new(Room::new(size, parts));
        self.map.store(new.clone());
        for e in old.all().into_iter().filter(|e| new.peek(&e.key).is_none()) {
            let (weight, cost) = (e.weight(), e.s.runtime_us);
            new.insert(e, weight, cost).evicted.iter().for_each(|e| self.evictions.note(e));
        }
    }
    pub fn get(&self, key: &Key) -> Option<Arc<Entry>> {
        self.map.load().get(key)
    }
    pub fn peek(&self, key: &Key) -> Option<Arc<Entry>> {
        self.map.load().peek(key)
    }
    pub fn all(&self) -> Vec<Arc<Entry>> {
        self.map.load().all()
    }
    /// What lists of results keep instead of a key.
    pub fn hash(e: &Entry) -> u64 {
        mix(e.key)
    }
    pub fn peek_hash(&self, hash: u64, is: impl Fn(&Entry) -> bool) -> Option<Arc<Entry>> {
        self.map.load().peek_hash(hash, is)
    }
    pub fn retain(&self, f: impl Fn(&Entry) -> bool) {
        self.map.load().retain(f);
    }
    /// By hash, see `peek_hash`.
    pub fn remove_all<T>(&self, list: &mut [(u64, T)], is: impl Fn(&Entry, &T) -> bool) -> Vec<Arc<Entry>> {
        self.map.load().remove_all(list, is)
    }
    pub fn parts(&self) -> u32 {
        self.map.load().parts()
    }
    pub fn remove(&self, key: &Key, created: u64) -> Option<Arc<Entry>> {
        self.map.load().remove_if(key, |x| x.s.created == created)
    }
    pub fn compact(&self, sparse: impl Fn(&[*const u8]) -> Vec<bool>) -> usize {
        self.map.load().compact(sparse)
    }
    /// See whether more than this part is in use.
    pub fn measure(&self, part: f64) {
        let m = self.map.load();
        self.tight.store(m.weight() as f64 > m.capacity() as f64 * part, Relaxed);
    }
    pub fn capacity(&self) -> u64 {
        self.size.load(Relaxed)
    }
    pub fn weight(&self) -> u64 {
        self.map.load().weight()
    }
    /// Use only this part of the memory for results.
    pub fn set_part(&self, part: f64) {
        self.part.store(part.to_bits(), Relaxed);
        self.resize(self.capacity());
    }
    /// `cost`: what it takes to get it again, in microseconds.
    pub fn insert(&self, e: &Arc<Entry>, cost: u64) {
        e.keep();
        let gone = self.map.load().insert(e.clone(), e.weight(), cost);
        if let Some(old) = gone.replaced {
            old.set(REPLACED, true);
        }
        gone.evicted.iter().for_each(|e| self.evictions.note(e));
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
            assert!(l.map.load().largest() >= 4 * max, "{size} {max}");
            assert!(l.capacity() >= size);
        }
        // Smaller than one result: still works.
        assert_eq!(Local::new(1 << 20, 4 << 20).map.load().parts(), 1);
    }

    /// A cache of small results is mostly made of this. Think twice before a field is added.
    #[test]
    fn entries_are_small() {
        assert_eq!(size_of::<Entry>() + 2 * size_of::<usize>(), 160);
        for (n, m) in [(0, 0), (1, 16), (128, 128), (129, 160), (160, 160), (161, 192), (257, 320), (5000, 5120)] {
            assert_eq!(allocated(n), m);
        }
    }

    #[test]
    fn what_is_the_same_is_kept_once() {
        let s = Same::default();
        let a = s.get("a".to_string());
        assert!(Arc::ptr_eq(&a, &s.get("a".to_string())) && !Arc::ptr_eq(&a, &s.get("b".to_string())));
        (0..5000).for_each(|i| drop(s.get(i.to_string())));
        assert!(s.all.len() <= 2000 && Arc::ptr_eq(&a, &s.get("a".to_string())), "{}", s.all.len());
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
            digest: digest.clone(),
            reads: Default::default(),
            hints: Hints::default(),
            mins: Mins { each: Arc::new([]), least: 0, unknown: false },
        });
        let l = Local::new(1 << 20, 100 << 10);
        let put = |k: u128| {
            let s = Stored {
                times: Times { created: now_ms(), expires: now_ms() + 60_000, runtime_us: 1, ..Default::default() },
                wire: vec![0; 10_000].into(),
                status_at: vec![],
                load: 0.0,
            };
            l.insert(&Entry::new(k, &s, spec.clone(), &Cmd::Query(sql.clone())), 1);
        };
        // All parts of an entry come back, also in its other form. Both count the uses together.
        for cmd in [Cmd::Query(sql.clone()), Cmd::Stmt { sql: sql.clone(), exec: Bytes::from_static(b"xyz") }] {
            let times = Times { created: now_ms(), expires: now_ms() + 60_000, ..Default::default() };
            let s = Stored { times, status_at: vec![3, 5], load: 0.5, wire: Bytes::from_static(b"abc\x02\0\x03\0def") };
            let e = Entry::new(9, &s, spec.clone(), &cmd);
            e.hit();
            let p = e.with(&lz4_flex::compress_prepend_size(&s.wire), s.wire.len() as u32);
            [&e, &p, &p].iter().for_each(|e| e.hit());
            for e in [&e, &p, &p.with(&p.plain(), 0)] {
                assert_eq!(
                    (e.cmd(), &e.plain()[..], e.len(), e.hits(), e.load),
                    (cmd.clone(), &s.wire[..], 10, 4, 0.5)
                );
                assert_eq!(&e.wire_for(STATUS_AUTOCOMMIT)[..], b"abc\x02\0\x02\0def");
                assert_eq!(&e.wire_for(0)[..], b"abc\0\0\0\0def");
            }
        }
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
        assert!(l.map.load().parts() > 1 && l.all().len() as u64 == before);
        assert_eq!((stats.totals().local_entries, l.capacity()), (before, 64 << 20));
        (300..600).for_each(put);
        assert_eq!(stats.totals().local_entries, before + 300);
        // Half of it is overhead. A new size keeps that part.
        l.set_part(0.5);
        l.resize(128 << 20);
        assert_eq!((l.capacity(), l.map.load().capacity()), (128 << 20, 64 << 20));
        l.set_part(1.0);
        l.resize(1 << 20);
        let t = stats.totals();
        assert_eq!((t.local_entries, t.local_bytes), (l.map.load().len() as u64, l.map.load().weight()));
        assert!(t.local_bytes > 900_000 && t.local_bytes <= 1 << 20, "{}", t.local_bytes);
        drop(l);
        assert_eq!(stats.totals().local_bytes, 0);
    }
}
