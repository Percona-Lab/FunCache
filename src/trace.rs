//! A recording of what happens to queries, to find out later what the cache could do better: `funcache capture`.
//!
//! Queries are followed by their key: either everything that happens to a key is in it, or nothing. The part of the keys
//! adapts itself, so that the recording stays within its size however much traffic there is.
//! It has no values of queries and no results, only hashes.

use crate::cache::{Entry, Key};
use crate::stats::{Digest, Stripes, now_ms};
use crate::tenants::Tenant;
use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwapOption;
use bytes::Bytes;
use flate2::{Compression, write::GzEncoder};
use parking_lot::Mutex;
use serde_json::{Value, json};
use std::borrow::Cow;
use std::collections::HashMap;
use std::io::Write;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// About 10 to 15 bytes each, compressed.
const MAX_EVENTS: u64 = 1_000_000;
const MAX_BYTES: usize = 64 << 20;
/// Not yet written.
const MAX_WAITING: usize = 200_000;
pub const MAX_SECONDS: u64 = 86_400;
/// A finished recording that nobody has fetched is dropped after this time.
const KEEP: Duration = Duration::from_secs(3600);

#[derive(Default)]
pub struct Trace {
    on: AtomicBool,
    run: ArcSwapOption<Run>,
}

pub struct Run {
    start: Instant,
    started_ms: u64,
    seconds: u64,
    /// Record texts of queries and names of tables and users; otherwise hashes with this salt.
    names: Option<()>,
    salt: [u8; 32],
    /// Keys are followed if these bits are 0.
    mask: AtomicU64,
    waiting: Mutex<Vec<(u64, Event)>>,
    lost: AtomicU64,
    stop: AtomicBool,
    out: Mutex<Out>,
}

pub enum Event {
    /// An answer to a client.
    Query { key: Key, digest: Arc<Digest>, user: Arc<Tenant>, note: Note, why: Cow<'static, str>, source: &'static str },
    /// A result went into local memory.
    Stored {
        key: Key,
        digest: Arc<Digest>,
        tables: Arc<[String]>,
        refresh: bool,
        ttl_ms: u64,
        min_ttl: u64,
        age_ms: u64,
        us: u64,
        bytes: u64,
        hash: u32,
    },
    /// It is gone.
    Ended { key: Key, why: &'static str, hits: u32, refresh: bool, age_ms: u64 },
    /// A popular result was not refreshed.
    NoRefresh { key: Key, why: &'static str },
    /// The database, or a client through this proxy, has changed a table.
    Changed { table: String, own: bool },
}

/// What is known about a query while it runs.
#[derive(Clone, Copy)]
pub struct Note {
    pub since: Instant,
    pub why: &'static str,
    pub us: u64,
    pub db_us: u64,
    pub bytes: u64,
}

struct Out {
    gz: Option<GzEncoder<Vec<u8>>>,
    done: Option<Bytes>,
    begun: bool,
    events: u64,
    patterns: HashMap<u64, usize>,
    names: HashMap<String, usize>,
    lists: HashMap<Vec<String>, usize>,
    changed: HashMap<(String, bool), u64>,
}

impl Trace {
    /// The recording, if there is one that follows this key.
    pub fn follows(&self, key: Key) -> Option<Arc<Run>> {
        self.now().filter(|r| key as u64 & r.mask.load(Relaxed) == 0)
    }
    /// Costs next to nothing if nothing is recorded.
    fn now(&self) -> Option<Arc<Run>> {
        if self.on.load(Relaxed) { self.run.load_full() } else { None }
    }
    pub fn add(&self, key: Key, e: impl FnOnce() -> Event) {
        if let Some(r) = self.follows(key) {
            r.add(e());
        }
    }
    pub fn changed(&self, table: &str, own: bool) {
        if let Some(r) = self.now() {
            r.add(Event::Changed { table: table.into(), own });
        }
    }

    pub fn start(stats: &Arc<Stripes>, seconds: u64, names: bool) -> Result<()> {
        ensure!((1..=MAX_SECONDS).contains(&seconds), "possible are 1 to {MAX_SECONDS} seconds");
        let t = &stats.trace;
        ensure!(!t.on.swap(true, Relaxed), "a recording is running already");
        let mut salt = [0; 32];
        aws_lc_rs::rand::fill(&mut salt).ok().context("random numbers")?;
        let r = Arc::new(Run {
            start: Instant::now(),
            started_ms: now_ms(),
            seconds,
            names: names.then_some(()),
            salt,
            mask: AtomicU64::new(0),
            waiting: Default::default(),
            lost: AtomicU64::new(0),
            stop: AtomicBool::new(false),
            out: Mutex::new(Out {
                gz: Some(GzEncoder::new(vec![], Compression::new(6))),
                done: None,
                begun: false,
                events: 0,
                patterns: HashMap::new(),
                names: HashMap::new(),
                lists: HashMap::new(),
                changed: HashMap::new(),
            }),
        });
        t.run.store(Some(r.clone()));
        let stats = stats.clone();
        tokio::spawn(async move {
            let mut second = 0;
            let mut tick = tokio::time::interval(Duration::from_millis(200));
            loop {
                tick.tick().await;
                let at = r.start.elapsed().as_secs();
                let end = at >= seconds || r.stop.load(Relaxed);
                let totals = (at > second || end).then(|| stats.totals());
                second = at;
                if end {
                    stats.trace.on.store(false, Relaxed);
                }
                let me = r.clone();
                let full = tokio::task::spawn_blocking(move || me.write(totals, end)).await.unwrap_or(true);
                if end {
                    break;
                }
                if full {
                    r.stop.store(true, Relaxed);
                }
            }
            tokio::time::sleep(KEEP).await;
            let same = stats.trace.run.load().as_ref().is_some_and(|x| Arc::ptr_eq(x, &r));
            if same {
                stats.trace.run.store(None);
            }
        });
        Ok(())
    }
    pub fn stop(&self) {
        if let Some(r) = &*self.run.load() {
            r.stop.store(true, Relaxed);
        }
    }
    pub fn status(&self) -> Value {
        let Some(r) = self.run.load_full() else { return json!({ "running": false, "ready": false }) };
        let o = r.out.lock();
        json!({
            "running": o.done.is_none(),
            "ready": o.done.is_some(),
            "seconds": r.seconds,
            "elapsed": r.start.elapsed().as_secs(),
            "events": o.events,
            "lost": r.lost.load(Relaxed),
            "one_key_in": r.mask.load(Relaxed) + 1,
            "bytes": o.done.as_ref().map(|d| d.len()).or(o.gz.as_ref().map(|g| g.get_ref().len())),
        })
    }
    /// The finished recording: lines of JSON, compressed with gzip.
    pub fn data(&self) -> Option<Bytes> {
        self.run.load_full()?.out.lock().done.clone()
    }
}

impl Run {
    pub fn add(&self, e: Event) {
        let at = self.start.elapsed().as_micros() as u64;
        let mut w = self.waiting.lock();
        if w.len() < MAX_WAITING {
            w.push((at, e));
        } else {
            self.lost.fetch_add(1, Relaxed);
        }
    }

    /// Returns whether there is no more space.
    fn write(&self, totals: Option<crate::stats::TotalCounts>, end: bool) -> bool {
        let events = std::mem::take(&mut *self.waiting.lock());
        let mut o = self.out.lock();
        if o.gz.is_none() {
            return true;
        }
        if !std::mem::replace(&mut o.begun, true) {
            o.line(json!(["start", self.started_ms, self.seconds, self.names.is_some()]));
        }
        for (at, e) in events {
            self.one(&mut o, at, e);
        }
        if let Some(t) = totals {
            let at = self.start.elapsed().as_micros() as u64;
            let hits = t.hit_local + t.hit_shared + t.coalesced;
            o.line(json!(["l", at, t.queries, hits, t.miss, t.backend_us, t.refresh_us, t.local_bytes, t.evicted]));
        }
        // Within the size: up to now, not more than this part of the time has passed.
        let part = (self.start.elapsed().as_secs_f64() / self.seconds as f64).min(1.0) * 0.95 + 0.05;
        if o.events as f64 > MAX_EVENTS as f64 * part {
            let mask = self.mask.load(Relaxed) << 1 | 1;
            self.mask.store(mask, Relaxed);
            o.line(json!(["one_key_in", self.start.elapsed().as_micros() as u64, mask + 1]));
        }
        if end {
            o.line(json!(["end", self.start.elapsed().as_micros() as u64, self.lost.load(Relaxed)]));
            let gz = o.gz.take().and_then(|g| g.finish().ok()).unwrap_or_default();
            o.done = Some(gz.into());
            (o.patterns, o.names, o.lists, o.changed) = Default::default();
        }
        o.gz.as_ref().is_some_and(|g| g.get_ref().len() > MAX_BYTES) || o.events > 2 * MAX_EVENTS
    }

    fn name(&self, o: &mut Out, n: &str) -> usize {
        if let Some(i) = o.names.get(n) {
            return *i;
        }
        let i = o.names.len();
        o.names.insert(n.into(), i);
        let text = self.show(n);
        o.line(json!(["N", i, text]));
        i
    }
    fn show(&self, n: &str) -> String {
        match self.names {
            Some(()) => n.into(),
            None if n == "*" => n.into(),
            None => blake3::keyed_hash(&self.salt, n.as_bytes()).to_hex()[..12].into(),
        }
    }
    fn pattern(&self, o: &mut Out, d: &Digest) -> usize {
        if let Some(i) = o.patterns.get(&d.id) {
            return *i;
        }
        let i = o.patterns.len();
        o.patterns.insert(d.id, i);
        let text = self.names.map(|_| &d.text);
        o.line(json!(["P", i, self.show(&d.id_text), text]));
        i
    }
    fn list(&self, o: &mut Out, l: &[String]) -> usize {
        if let Some(i) = o.lists.get(l) {
            return *i;
        }
        let i = o.lists.len();
        o.lists.insert(l.to_vec(), i);
        let names: Vec<usize> = l.iter().map(|n| self.name(o, n)).collect();
        o.line(json!(["T", i, names]));
        i
    }
    fn one(&self, o: &mut Out, at: u64, e: Event) {
        // Numbers of up to 53 bits, which all JSON parsers can read. The lowest are those that decide who is followed, so
        // that who reads this can leave out what was not followed to the end.
        let short = |k: Key| k as u64 & ((1 << 53) - 1);
        let v = match e {
            Event::Query { key, digest, user, note: n, why, source } => {
                let (p, u) = (self.pattern(o, &digest), self.name(o, &user.name));
                json!(["q", at, short(key), p, u, source, why, n.us, n.db_us, n.bytes])
            }
            Event::Stored { key, digest, tables, refresh, ttl_ms, min_ttl, age_ms, us, bytes, hash } => {
                let (p, l) = (self.pattern(o, &digest), self.list(o, &tables));
                json!(["s", at, short(key), p, l, refresh as u8, ttl_ms, min_ttl, age_ms, us, bytes, hash])
            }
            Event::Ended { key, why, hits, refresh, age_ms } => {
                json!(["e", at, short(key), why, hits, refresh as u8, age_ms])
            }
            Event::NoRefresh { key, why } => json!(["r", at, short(key), why]),
            Event::Changed { table, own } => {
                // Of many within a moment, one is enough.
                let id = (table, own);
                if o.changed.get(&id).is_some_and(|last| at < last + 10_000) {
                    return;
                }
                let i = self.name(o, &id.0);
                o.changed.insert(id, at);
                json!([if own { "w" } else { "c" }, at, i])
            }
        };
        o.events += 1;
        o.line(v);
    }
}

impl Out {
    fn line(&mut self, v: Value) {
        if let Some(g) = &mut self.gz {
            let _ = writeln!(g, "{v}");
        }
    }
}

pub fn stored(e: &Entry, refresh: bool) {
    e.spec.ctx.stats.trace.add(e.key, || Event::Stored {
        key: e.key,
        digest: e.spec.digest.clone(),
        tables: e.spec.reads.tables.clone(),
        refresh,
        ttl_ms: e.s.expires.saturating_sub(e.s.created),
        min_ttl: e.spec.mins.least,
        age_ms: now_ms().saturating_sub(e.s.created),
        us: e.s.runtime_us,
        bytes: e.weight(),
        hash: xxhash_rust::xxh3::xxh3_64(&e.plain()) as u32,
    });
}
