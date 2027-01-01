//! Is the cache worth it, and what could be better? Answers from the statistics, in plain words.

use crate::app::App;
use crate::policy::No;
use crate::stats::{
    Counts, HistCounts, Registry, Row, SOURCE_NAMES, SOURCES, TTLS_MS, TimesCounts, TotalCounts, now_ms,
};
use anyhow::{Result, bail};
use parking_lot::Mutex;
use serde::Serialize;
use serde_json::Value;
use std::collections::{HashMap, VecDeque};
use std::fmt::Write;
use std::sync::atomic::Ordering::Relaxed;

/// What was counted in a piece of time.
#[derive(Clone, Default)]
struct Slice {
    from: u64,
    to: u64,
    totals: TotalCounts,
    times: TimesCounts,
    queries: HashMap<u64, Counts>,
}

/// Patterns kept per slice: those with the most database time, with and without the cache.
const KEEP: usize = 100;
const MINUTES: usize = 60;
const LONG_MS: u64 = 600_000;
pub const DAY_MS: u64 = 86_400_000;

impl Slice {
    fn add(&mut self, o: &Slice) {
        if self.to == 0 {
            self.from = o.from;
        }
        self.to = o.to;
        self.totals = self.totals.plus(&o.totals);
        self.times = self.times.plus(&o.times);
        for (id, c) in &o.queries {
            let q = self.queries.entry(*id).or_default();
            *q = q.plus(c);
        }
    }
    fn trim(&mut self) {
        if self.queries.len() > KEEP {
            let mut v: Vec<_> = self.queries.drain().collect();
            v.sort_by_key(|(_, c)| std::cmp::Reverse(c.backend_us + c.saved_us));
            v.truncate(KEEP);
            self.queries = v.into_iter().collect();
        }
    }
}

/// The last hour in minutes and the last day in pieces of ten minutes.
#[derive(Default)]
pub struct History(Mutex<Inner>);
#[derive(Default)]
struct Inner {
    /// All counters at the end of the last slice.
    last: Slice,
    minutes: VecDeque<Slice>,
    long: VecDeque<Slice>,
}

fn live(reg: &Registry) -> Slice {
    Slice {
        from: 0,
        to: now_ms(),
        totals: reg.stripes.totals(),
        times: reg.stripes.times(),
        queries: reg.digests.iter().map(|d| (d.id, d.c.get())).collect(),
    }
}

impl Inner {
    fn since_last(&self, now: &Slice) -> Slice {
        let mut queries = HashMap::new();
        for (id, c) in &now.queries {
            let d = match self.last.queries.get(id) {
                // Forgotten and seen again: counts from zero.
                Some(l) if l.calls <= c.calls => c.minus(l),
                _ => *c,
            };
            if d.calls + d.refresh + d.refresh_used + d.refresh_unused > 0 {
                queries.insert(*id, d);
            }
        }
        let mut s = Slice {
            from: self.last.to,
            to: now.to,
            totals: now.totals.minus(&self.last.totals),
            times: now.times.minus(&self.last.times),
            queries,
        };
        s.trim();
        s
    }
}

impl History {
    pub fn tick(&self, reg: &Registry) {
        self.push(live(reg));
    }
    fn push(&self, now: Slice) {
        let mut h = self.0.lock();
        let s = h.since_last(&now);
        let end = now.to;
        h.last = now;
        h.minutes.push_back(s);
        if h.minutes.len() > MINUTES {
            let old = h.minutes.pop_front().unwrap();
            match h.long.back_mut().filter(|l| old.to - l.from <= LONG_MS) {
                Some(l) => {
                    l.add(&old);
                    l.trim();
                }
                None => h.long.push_back(old),
            }
            h.long.retain(|l| l.to + DAY_MS > end);
        }
    }
    fn since(&self, now: Slice, from: u64) -> Slice {
        let h = self.0.lock();
        let mut sum = Slice::default();
        // Slices that lie at least half in the period.
        h.long.iter().chain(&h.minutes).filter(|s| (s.from + s.to) / 2 >= from).for_each(|s| sum.add(s));
        sum.add(&h.since_last(&now));
        sum
    }
}

pub fn pct(x: u64, of: u64) -> f64 {
    if of == 0 { 0.0 } else { (x as f64 * 1000.0 / of as f64).round() / 10.0 }
}

#[derive(Serialize)]
pub struct Answers {
    source: &'static str,
    queries: u64,
    pct: f64,
    bytes: u64,
    median_ms: Option<f64>,
    p95_ms: Option<f64>,
    p99_ms: Option<f64>,
    avg_ms: Option<f64>,
}

#[derive(Serialize)]
struct Line {
    id: String,
    text: String,
    calls: u64,
    hit_pct: f64,
    ttl_ms: u64,
    avg_ms: f64,
    database_ms: f64,
    /// Avoided, less refreshes.
    saved_ms: f64,
    refreshes: u64,
    refreshes_unused: u64,
    refreshes_unused_ms: f64,
    refreshes_unchanged_pct: f64,
    asked_again: u64,
    asked_again_younger_pct: [f64; 4],
    #[serde(skip_serializing_if = "Option::is_none")]
    better: Option<Better>,
    #[serde(skip_serializing_if = "Option::is_none")]
    command: Option<String>,
}

/// A TTL found by playing a cache with several TTLs.
#[derive(Serialize)]
struct Better {
    ttl_ms: u64,
    hit_pct: f64,
    /// Answers that would have been different from the database's; None = too few comparisons.
    outdated_pct: Option<f64>,
    saves_ms: f64,
}

#[derive(Serialize)]
struct Reason {
    reason: String,
    queries: u64,
    pct: f64,
    database_ms: f64,
}

#[derive(Serialize)]
pub struct Report {
    node: String,
    server_group: String,
    from: u64,
    to: u64,
    queries: u64,
    from_cache_pct: f64,
    database_ms: f64,
    without_cache_ms: f64,
    saved_pct: f64,
    answers: Vec<Answers>,
    local: Local,
    #[serde(skip_serializing_if = "Option::is_none")]
    shared: Option<Shared>,
    #[serde(skip_serializing_if = "Option::is_none")]
    changes: Option<Changed>,
    refresh: Refresh,
    works: Vec<Line>,
    weak: Vec<Line>,
    wasted_refreshes: Vec<Line>,
    candidates: Vec<Line>,
    /// Asked again and again because their data changes.
    changing: Vec<Line>,
    not_cached: Vec<Reason>,
    advice: Vec<String>,
}

#[derive(Serialize)]
struct Local {
    entries: usize,
    bytes: u64,
    max_bytes: u64,
    evicted: u64,
    /// Results kept compressed, and the memory that this saves.
    compressed_entries: u64,
    saved_bytes: u64,
    expired: u64,
    /// Asked again after the eviction, while the result would still have been valid.
    evicted_too_early: u64,
    of_these_found_in_shared: u64,
}

#[derive(Serialize)]
struct Shared {
    available: bool,
    bytes: u64,
    max_bytes: u64,
    lookups: u64,
    found: u64,
    found_pct: f64,
    lookup_median_ms: Option<f64>,
    lookup_p99_ms: Option<f64>,
    not_found_median_ms: Option<f64>,
    stored: u64,
    stored_bytes: u64,
    not_stored_full: u64,
    short_ttl: u64,
    /// Not asked, because that takes longer than it would save.
    not_worth: u64,
    average_lookup_ms: Option<f64>,
    errors: u64,
}

/// Results that could not be used because of changes in the database.
#[derive(Serialize)]
struct Changed {
    /// "log", or "writes" if only those that pass through FunCache are known.
    by: &'static str,
    working: bool,
    problem: Option<String>,
    asked_again: u64,
    /// By age of the result: with a minimum TTL of 1s, 10s, 1m, 10m it would have been used.
    younger_pct: [f64; 4],
    unconfirmed: u64,
}

#[derive(Serialize)]
struct Refresh {
    enabled: bool,
    done: u64,
    database_ms: f64,
    /// Results of refreshes that are gone from the cache: how many were used at least once.
    used: u64,
    unused: u64,
    used_pct: Option<f64>,
    /// Answers given from them.
    answers: u64,
    /// Time clients would have waited for the used ones.
    waiting_avoided_ms: f64,
    unused_database_ms: f64,
    unchanged_pct: f64,
    by_other_proxies: u64,
    /// Popular results that expired all the same, and what stood in the way.
    missed: u64,
    missed_ms: f64,
    no_connection: u64,
    failed: u64,
}

fn ms(us: u64) -> f64 {
    (us as f64 / 10.0).round() / 100.0
}

/// TTLs with more outdated answers than this are proposed only if all have more.
const OUTDATED_PCT: f64 = 5.0;

/// The shortest TTL that gives most of what a long one would give.
fn better(c: &Counts) -> Option<Better> {
    let total = c.backend_us.saturating_sub(c.refresh_us) + c.saved_us;
    if c.sampled < 20 {
        return None;
    }
    let mut all: Vec<Better> = (0..4)
        .map(|i| Better {
            ttl_ms: TTLS_MS[i],
            hit_pct: pct(c.would_hit[i], c.sampled),
            outdated_pct: (c.checked[i] >= 10).then(|| pct(c.outdated[i], c.checked[i])),
            saves_ms: ms((total as f64 * c.would_hit[i] as f64 / c.sampled as f64) as u64),
        })
        .filter(|b| b.hit_pct > 0.0)
        .collect();
    let good = |b: &Better| b.outdated_pct.is_none_or(|o| o <= OUTDATED_PCT);
    if all.iter().any(good) {
        all.retain(good);
    } else {
        // Changes all the time. The shortest TTL; the reader decides whether old results are acceptable.
        all.truncate(1);
    }
    let max = all.iter().map(|b| b.hit_pct).fold(0.0, f64::max);
    all.into_iter().find(|b| b.hit_pct >= 0.8 * max)
}

fn line(r: &Row) -> Line {
    let c = &r.c;
    Line {
        id: r.id.clone(),
        text: r.text.clone(),
        calls: c.calls,
        hit_pct: pct(c.hits(), c.calls),
        ttl_ms: r.ttl_ms,
        avg_ms: ms(c.backend_us.checked_div(c.backend_calls).unwrap_or(0)),
        database_ms: ms(c.backend_us),
        saved_ms: c.net_us() as f64 / 1000.0,
        refreshes: c.refresh,
        refreshes_unused: c.refresh_unused,
        refreshes_unused_ms: ms(c.refresh_unused_us),
        refreshes_unchanged_pct: pct(c.refresh_same, c.refresh),
        asked_again: c.changed,
        asked_again_younger_pct: c.changed_age.map(|n| pct(n, c.changed)),
        better: None,
        command: None,
    }
}

/// All counters of a period, and the patterns seen in it.
fn slice(a: &App, since_ms: Option<u64>) -> Result<Slice> {
    let now = live(&a.reg);
    let to = now.to;
    Ok(match (since_ms, &*a.history.load()) {
        // Longer ago than the start: everything.
        (Some(n), _) if to.saturating_sub(n) <= a.started => Slice { from: a.started, ..now },
        (Some(_), None) => bail!("only available with stats.history = true"),
        (Some(n), Some(h)) => {
            let mut s = h.since(now, to - n);
            s.from = s.from.max(a.started);
            s
        }
        (None, _) => Slice { from: a.started, ..now },
    })
}
/// The query patterns of a period, and when it began.
pub fn rows(a: &App, since_ms: Option<u64>) -> Result<(u64, Vec<Row>)> {
    let s = slice(a, since_ms)?;
    Ok((s.from, rows_of(a, &s)))
}
fn rows_of(a: &App, s: &Slice) -> Vec<Row> {
    s.queries
        .iter()
        .filter_map(|(id, c)| Some(Row { c: *c, ..a.reg.digests.get(id)?.row() }))
        .filter(|r| r.c.calls > 0 || r.c.refresh > 0)
        .collect()
}

pub fn build(a: &App, since_ms: Option<u64>) -> Result<Report> {
    let s = slice(a, since_ms)?;
    let rows = rows_of(a, &s);
    let max = a.shared.as_ref().map_or(0, |s| s.cluster.size());
    let max = a.quota.load().shared_size.map_or(max, |q| q.0.min(max));
    let shared = a.shared.as_ref().map(|x| (x.cluster.any_up(), x.bytes.load(Relaxed), max));
    let t = a.reg.stripes.totals();
    let local = (t.local_entries as usize, t.local_bytes, a.local().capacity());
    let mut r = make(&s, rows, local, shared, a.cfg.prefetch.enabled);
    (r.local.compressed_entries, r.local.saved_bytes) = (t.local_packed, t.local_saved);
    r.node = a.node.clone();
    r.server_group = a.cfg.cluster.clone();
    if let (Some(r), Some(s)) = (&mut r.shared, &a.shared) {
        r.average_lookup_ms = s.cluster.look.get().map(|us| us / 1000.0);
    }
    r.changes = a.changes.on().then(|| Changed {
        by: a.changes.by().unwrap_or("log"),
        working: a.changes.working(),
        problem: a.changes.beat().problem,
        asked_again: s.totals.changed,
        younger_pct: s.totals.changed_age.map(|n| pct(n, s.totals.changed)),
        unconfirmed: s.totals.unconfirmed,
    });
    Ok(r)
}

fn make(s: &Slice, mut rows: Vec<Row>, local: (usize, u64, u64), shared: Option<(bool, u64, u64)>, on: bool) -> Report {
    let t = &s.totals;
    let counts = [t.hit_local, t.hit_shared, t.coalesced, t.miss, t.bypass];
    let from_cache = t.hit_local + t.hit_shared + t.coalesced;
    let time = |h: &HistCounts, q| h.quantile(q);
    let times = s.times.all();
    let answers = (0..SOURCES)
        .map(|i| Answers {
            source: SOURCE_NAMES[i],
            queries: counts[i],
            pct: pct(counts[i], t.queries),
            bytes: t.bytes[i],
            median_ms: time(times[i], 0.5),
            p95_ms: time(times[i], 0.95),
            p99_ms: time(times[i], 0.99),
            avg_ms: times[i].avg(),
        })
        .collect();
    let without = t.backend_us.saturating_sub(t.refresh_us) + t.saved_us;
    let mut advice = vec![];

    // Queries for which the cache is on.
    let cached = |r: &Row| r.c.hits() + r.c.miss > 0;
    rows.sort_by_key(|r| std::cmp::Reverse(r.c.net_us()));
    // Listed separately: a longer TTL would not help.
    let changes_often = |r: &Row| r.c.changed >= 10 && r.c.changed * 10 >= r.c.calls;
    let mut weak: Vec<&Row> = vec![];
    let mut works = vec![];
    for r in rows.iter().filter(|r| cached(r)) {
        let useful = r.c.net_us() > 0 && r.c.hits() * 10 >= r.c.hits() + r.c.miss;
        if useful {
            works.push(line(r));
        } else if r.c.hits() + r.c.miss >= 20 && !changes_often(r) {
            weak.push(r);
        }
    }
    weak.sort_by_key(|r| std::cmp::Reverse(r.c.miss + r.c.refresh));
    let weak: Vec<Line> = weak
        .into_iter()
        .take(10)
        .map(|r| {
            let b =
                better(&r.c).filter(|b| b.ttl_ms > r.ttl_ms && b.hit_pct >= 2.0 * pct(r.c.hits(), r.c.calls) + 10.0);
            Line { command: b.as_ref().map(|b| set(&r.id, b.ttl_ms, "")), better: b, ..line(r) }
        })
        .collect();
    works.truncate(10);

    // Lines below a thousandth of the time the cache can do something about are not worth reading.
    let within_reach: u64 = rows
        .iter()
        .filter(|r| cached(r) || r.not_cached.as_deref() == Some("no_rule"))
        .map(|r| r.c.backend_us + r.c.saved_us)
        .sum();
    let mut candidates: Vec<Line> = rows
        .iter()
        .filter(|r| !cached(r) && r.not_cached.as_deref() == Some("no_rule"))
        .filter_map(|r| {
            let b = better(&r.c).filter(|b| b.saves_ms * 1_000_000.0 >= within_reach as f64)?;
            Some(Line { command: Some(set(&r.id, b.ttl_ms, "")), better: Some(b), ..line(r) })
        })
        .collect();
    let gain = |l: &Line| l.better.as_ref().map_or(0.0, |b| b.saves_ms);
    candidates.sort_by(|x, y| gain(y).total_cmp(&gain(x)));
    candidates.truncate(10);

    // More time spent on results nobody used than on those that were used.
    let mut wasted: Vec<&Row> = rows
        .iter()
        .filter(|r| r.c.refresh_unused_us > r.c.refresh_used_us && r.c.refresh_unused_us * 1000 >= within_reach)
        .collect();
    wasted.sort_by_key(|r| std::cmp::Reverse(r.c.refresh_unused_us));
    let wasted: Vec<Line> = wasted
        .into_iter()
        .take(5)
        .map(|r| Line { command: Some(set(&r.id, r.ttl_ms, " --prefetch false")), ..line(r) })
        .collect();

    let mut not_cached: Vec<Reason> = No::ALL
        .iter()
        .enumerate()
        .filter(|(i, _)| t.not_cached[*i] > 0)
        .map(|(i, n)| Reason {
            reason: n.name(),
            queries: t.not_cached[i],
            pct: pct(t.not_cached[i], t.queries),
            database_ms: ms(t.not_cached_us[i]),
        })
        .collect();
    not_cached.sort_by(|x, y| y.database_ms.total_cmp(&x.database_ms));

    let early = t.early_shared + t.early_miss;
    if early * 100 >= from_cache + t.miss && early > 0 {
        advice.push(format!(
            "The local cache is too small: {} of cacheable queries asked for a result that had been removed to make \
             room. Raise cache.local_size.",
            p(pct(early, from_cache + t.miss))
        ));
    }
    let lookups = t.shared_found + t.shared_missing + t.shared_busy;
    if shared.is_some() {
        if t.shared_full > 0 {
            advice.push(format!(
                "The quota of the shared cache was used up: {} results were not stored. Raise quota.shared_size or shorten TTLs.",
                n(t.shared_full)
            ));
        }
        if lookups >= 1000 && t.shared_found * 100 < lookups {
            advice.push(
                "The shared cache rarely has what this proxy asks for. It helps when several proxies get the same \
                 queries, or when the local cache is much smaller than what is asked for."
                    .into(),
            );
        }
    }
    let ended = t.refresh_used + t.refresh_unused;
    if t.refresh_unused_us > t.refresh_used_us && t.refresh_unused_us * 100 >= t.backend_us {
        advice.push(
            "Refreshes cost more than they bring: most of their time went into results nobody used. Raise \
             prefetch.min_hits, or turn them off for the queries listed below."
                .into(),
        );
    }
    if t.refresh_missed > 0 && t.refresh_no_connection > 0 {
        advice.push(format!(
            "{} popular results expired without a refresh, and refreshes often found no free connection. An account \
             for refreshes (prefetch.user) solves this.",
            n(t.refresh_missed)
        ));
    }
    let mut same: Vec<&Row> = rows
        .iter()
        .filter(|r| r.c.refresh >= 20 && r.c.refresh_same * 100 >= r.c.refresh * 99)
        .filter(|r| r.c.refresh_us * 100 >= t.backend_us)
        .collect();
    same.sort_by_key(|r| std::cmp::Reverse(r.c.refresh_us));
    for r in same.into_iter().take(3) {
        advice.push(format!(
            "Query {} hardly ever changes: {} of {} refreshes returned the same. A TTL above {} would save refreshes.",
            r.id,
            n(r.c.refresh_same),
            n(r.c.refresh),
            ttl(r.ttl_ms)
        ));
    }

    // The shortest minimum TTL that would have kept most of the results.
    let mut changing: Vec<Line> = rows
        .iter()
        .filter(|r| changes_often(r))
        .map(|r| {
            let l = line(r);
            let i = l.asked_again_younger_pct.iter().position(|p| *p >= 50.0).filter(|i| TTLS_MS[*i] <= r.ttl_ms);
            let command = i.map(|i| set(&r.id, r.ttl_ms, &format!(" --min-ttl {}", ttl(TTLS_MS[i]))));
            Line { command, ..l }
        })
        .collect();
    changing.sort_by_key(|l| std::cmp::Reverse(l.asked_again));
    changing.truncate(10);

    Report {
        node: String::new(),
        server_group: String::new(),
        from: s.from,
        to: s.to,
        queries: t.queries,
        from_cache_pct: pct(from_cache, t.queries),
        database_ms: ms(t.backend_us),
        without_cache_ms: ms(without),
        saved_pct: if without == 0 {
            0.0
        } else {
            (1000.0 - t.backend_us as f64 * 1000.0 / without as f64).round() / 10.0
        },
        answers,
        local: Local {
            entries: local.0,
            bytes: local.1,
            max_bytes: local.2,
            evicted: t.evicted,
            compressed_entries: 0,
            saved_bytes: 0,
            expired: t.expired,
            evicted_too_early: early,
            of_these_found_in_shared: t.early_shared,
        },
        shared: shared.map(|(available, bytes, max_bytes)| Shared {
            available,
            bytes,
            max_bytes,
            lookups,
            found: t.shared_found,
            found_pct: pct(t.shared_found, lookups),
            lookup_median_ms: s.times.found.quantile(0.5),
            lookup_p99_ms: s.times.found.quantile(0.99),
            not_found_median_ms: s.times.missing.quantile(0.5),
            stored: t.shared_stored,
            stored_bytes: t.shared_stored_bytes,
            not_stored_full: t.shared_full,
            short_ttl: t.shared_short_ttl,
            not_worth: t.shared_not_worth,
            average_lookup_ms: None,
            errors: t.shared_errors,
        }),
        changes: None,
        changing,
        refresh: Refresh {
            enabled: on,
            done: t.refresh,
            database_ms: ms(t.refresh_us),
            used: t.refresh_used,
            unused: t.refresh_unused,
            used_pct: (ended > 0).then(|| pct(t.refresh_used, ended)),
            answers: t.refresh_hits,
            waiting_avoided_ms: ms(t.refresh_used_us),
            unused_database_ms: ms(t.refresh_unused_us),
            unchanged_pct: pct(t.refresh_same, t.refresh),
            by_other_proxies: t.refresh_shared,
            missed: t.refresh_missed,
            missed_ms: ms(t.refresh_missed_us),
            no_connection: t.refresh_no_connection,
            failed: t.refresh_failed,
        },
        works,
        weak,
        wasted_refreshes: wasted,
        candidates,
        not_cached,
        advice,
    }
}

fn set(id: &str, ttl_ms: u64, more: &str) -> String {
    format!("funcache set query {id} --ttl {}{more}", ttl(ttl_ms))
}

// Formatting.

fn n(v: u64) -> String {
    let s = v.to_string();
    let mut o = String::new();
    for (i, c) in s.chars().enumerate() {
        if i > 0 && (s.len() - i) % 3 == 0 {
            o.push(',');
        }
        o.push(c);
    }
    o
}
fn p(v: f64) -> String {
    format!("{v:.1}%")
}
/// A time in milliseconds.
fn d(ms: f64) -> String {
    match ms {
        m if m < 0.0 => format!("-{}", d(-m)),
        m if m < 10.0 => format!("{m:.2} ms"),
        m if m < 1_000.0 => format!("{m:.0} ms"),
        m if m < 120_000.0 => format!("{:.1} s", m / 1e3),
        m if m < 7_200_000.0 => format!("{:.1} min", m / 6e4),
        m => format!("{:.1} h", m / 3.6e6),
    }
}
fn od(ms: Option<f64>) -> String {
    ms.map_or("-".into(), d)
}
fn size(b: u64) -> String {
    match b as f64 {
        x if x < 1024.0 => format!("{b} B"),
        x if x < 1048576.0 => format!("{:.0} KB", x / 1024.0),
        x if x < 1073741824.0 => format!("{:.1} MB", x / 1048576.0),
        x => format!("{:.1} GB", x / 1073741824.0),
    }
}
fn ttl(ms: u64) -> String {
    match ms {
        m if m % 3_600_000 == 0 && m > 0 => format!("{}h", m / 3_600_000),
        m if m % 60_000 == 0 && m > 0 => format!("{}m", m / 60_000),
        m if m % 1000 == 0 => format!("{}s", m / 1000),
        m => format!("{m}ms"),
    }
}
fn cut(s: &str, max: usize) -> String {
    if s.chars().count() <= max { s.into() } else { s.chars().take(max - 3).collect::<String>() + "..." }
}
/// Columns as wide as needed: the first one left, the others right. The last may be free text.
fn table(o: &mut String, rows: &[Vec<String>], last_is_text: bool) {
    let cols = rows.iter().map(|r| r.len()).max().unwrap_or(0);
    let w: Vec<usize> =
        (0..cols).map(|i| rows.iter().filter_map(|r| r.get(i)).map(|c| c.chars().count()).max().unwrap_or(0)).collect();
    for r in rows {
        let mut l = String::from("  ");
        for (i, c) in r.iter().enumerate() {
            let _ = if i == 0 || (last_is_text && i + 1 == cols) {
                write!(l, "{c:<0$}  ", w[i])
            } else {
                write!(l, "{c:>0$}  ", w[i])
            };
        }
        o.push_str(l.trim_end());
        o.push('\n');
    }
}
fn row(c: &[&str]) -> Vec<String> {
    c.iter().map(|s| s.to_string()).collect()
}

impl Report {
    pub fn text(&self) -> String {
        let mut o = String::new();
        self.write(&mut o).expect("writing to a string");
        o
    }

    fn write(&self, o: &mut String) -> std::fmt::Result {
        let (time, group) = (d((self.to - self.from) as f64), &self.server_group);
        writeln!(o, "FunCache report for the last {time} of server group {group}, proxy {}\n", self.node)?;
        if self.queries == 0 {
            return writeln!(o, "No queries.");
        }
        writeln!(o, "{} of {} queries were answered without the database.", p(self.from_cache_pct), n(self.queries))?;
        writeln!(
            o,
            "The database worked {}, instead of {} without the cache: {}.\n",
            d(self.database_ms),
            d(self.without_cache_ms),
            if self.saved_pct >= 0.0 {
                format!("{} saved", p(self.saved_pct))
            } else {
                format!("{} more, because of refreshes", p(-self.saved_pct))
            }
        )?;

        let mut t = vec![row(&["Answers from", "queries", "", "data", "median", "95%", "99%"])];
        let names = [
            "local cache",
            "shared cache",
            "shared a running query",
            "database, not in cache",
            "database, not cacheable",
        ];
        for (i, a) in self.answers.iter().enumerate() {
            if i == 1 && self.shared.is_none() {
                continue;
            }
            t.push(vec![
                names[i].into(),
                n(a.queries),
                p(a.pct),
                size(a.bytes),
                od(a.median_ms),
                od(a.p95_ms),
                od(a.p99_ms),
            ]);
        }
        table(o, &t, false);

        if !self.advice.is_empty() {
            writeln!(o, "\nAdvice")?;
            self.advice.iter().try_for_each(|a| writeln!(o, "  - {a}"))?;
        }

        let l = &self.local;
        writeln!(o, "\nLocal cache")?;
        writeln!(o, "  {} results, {} of {} used", n(l.entries as u64), size(l.bytes), size(l.max_bytes))?;
        if l.compressed_entries > 0 {
            writeln!(o, "  {} of them are compressed, which saves {}", n(l.compressed_entries), size(l.saved_bytes))?;
        }
        writeln!(o, "  {} results expired, {} were removed earlier to make room", n(l.expired), n(l.evicted))?;
        if l.evicted > 0 {
            write!(o, "  {} queries asked for a result that had been removed", n(l.evicted_too_early))?;
            match self.shared {
                Some(_) => writeln!(o, "; {} of them found it in the shared cache", n(l.of_these_found_in_shared))?,
                None => writeln!(o)?,
            }
        }
        if let Some(s) = &self.shared {
            writeln!(o, "\nShared cache{}", if s.available { "" } else { " (not available now)" })?;
            writeln!(o, "  {} of {} used", size(s.bytes), size(s.max_bytes))?;
            writeln!(
                o,
                "  {} lookups, {} found. Median time: {} if found, {} if not; 99%: {} if found",
                n(s.lookups),
                p(s.found_pct),
                od(s.lookup_median_ms),
                od(s.not_found_median_ms),
                od(s.lookup_p99_ms)
            )?;
            writeln!(o, "  {} results stored, {} before compression", n(s.stored), size(s.stored_bytes))?;
            if s.short_ttl > 0 {
                writeln!(o, "  {} times it was not asked, because the TTL is below shared.min_ttl", n(s.short_ttl))?;
            }
            if s.not_worth > 0 {
                writeln!(
                    o,
                    "  {} times it was not asked, because the database is fast enough: a lookup takes {}",
                    n(s.not_worth),
                    od(s.average_lookup_ms)
                )?;
            }
            if s.errors > 0 {
                writeln!(o, "  {} errors", n(s.errors))?;
            }
        }

        if let Some(c) = &self.changes {
            writeln!(o, "\nChanges in the database")?;
            match (c.working, &c.problem) {
                _ if c.by == "writes" => {
                    writeln!(o, "  Results end when a write to their tables passes through FunCache")?
                }
                (true, _) => writeln!(o, "  Followed: results end when their data changes")?,
                (_, Some(why)) => writeln!(o, "  NOT KNOWN: {why}")?,
                _ => writeln!(o, "  NOT KNOWN at the moment")?,
            }
            writeln!(o, "  {} queries were asked again because of changes", n(c.asked_again))?;
            if c.asked_again > 0 {
                let y: Vec<_> =
                    c.younger_pct.iter().zip(TTLS_MS).map(|(x, t)| format!("{}: {}", ttl(t), p(*x))).collect();
                writeln!(o, "  A minimum TTL would have avoided these: {}", y.join(", "))?;
            }
            if c.unconfirmed > 0 {
                writeln!(o, "  {} were asked again because changes were not known", n(c.unconfirmed))?;
            }
        }

        let r = &self.refresh;
        writeln!(o, "\nRefreshes ahead of expiry{}", if r.enabled { "" } else { " (turned off)" })?;
        if r.done + r.used + r.unused > 0 {
            writeln!(
                o,
                "  {} done, {} of database time; {} returned the same result as before",
                n(r.done),
                d(r.database_ms),
                p(r.unchanged_pct)
            )?;
            if let Some(u) = r.used_pct {
                writeln!(
                    o,
                    "  Used:   {} ({}). They gave {} answers and saved clients {} of waiting",
                    n(r.used),
                    p(u),
                    n(r.answers),
                    d(r.waiting_avoided_ms)
                )?;
                let here = if self.shared.is_some() { " on this proxy" } else { "" };
                writeln!(
                    o,
                    "  Unused: {} ({}){here}. They cost the database {} for nothing",
                    n(r.unused),
                    p(100.0 - u),
                    d(r.unused_database_ms)
                )?;
            }
        }
        write!(o, "  Missed: {} popular results expired without a refresh", n(r.missed))?;
        writeln!(o, "{}", if r.missed > 0 { format!(" ({} of query time)", d(r.missed_ms)) } else { String::new() })?;
        if r.no_connection + r.failed > 0 {
            writeln!(o, "  {} attempts found no free connection, {} failed", n(r.no_connection), n(r.failed))?;
        }

        let q = |l: &Line| cut(&l.text, 70);
        if !self.wasted_refreshes.is_empty() {
            writeln!(o, "\nRefreshes that are mostly wasted")?;
            let mut t = vec![row(&["id", "refreshes", "unused", "wasted", "query"])];
            for l in &self.wasted_refreshes {
                t.push(vec![l.id.clone(), n(l.refreshes), n(l.refreshes_unused), d(l.refreshes_unused_ms), q(l)]);
            }
            table(o, &t, true);
            commands(o, "To refresh them no more:", &self.wasted_refreshes)?;
        }
        if !self.works.is_empty() {
            writeln!(o, "\nWorks well")?;
            let mut t = vec![row(&["id", "calls", "cached", "ttl", "avg", "saved", "query"])];
            for l in &self.works {
                t.push(vec![l.id.clone(), n(l.calls), p(l.hit_pct), ttl(l.ttl_ms), d(l.avg_ms), d(l.saved_ms), q(l)]);
            }
            table(o, &t, true);
        }
        if !self.weak.is_empty() {
            writeln!(o, "\nCached with little or no benefit")?;
            let mut t = vec![row(&["id", "calls", "cached", "ttl", "avg", "saved", "query"])];
            for l in &self.weak {
                t.push(vec![l.id.clone(), n(l.calls), p(l.hit_pct), ttl(l.ttl_ms), d(l.avg_ms), d(l.saved_ms), q(l)]);
            }
            table(o, &t, true);
            commands(o, "A longer TTL would help:", &self.weak)?;
        }
        if !self.changing.is_empty() {
            writeln!(o, "\nData changes often")?;
            let mut t = vec![row(&["id", "calls", "cached", "asked again", "within 1s", "10s", "1m", "query"])];
            for l in &self.changing {
                let mut r = vec![l.id.clone(), n(l.calls), p(l.hit_pct), n(l.asked_again)];
                r.extend(l.asked_again_younger_pct[..3].iter().map(|x| p(*x)));
                r.push(q(l));
                t.push(r);
            }
            table(o, &t, true);
            commands(o, "If results may be that old although the data has changed:", &self.changing)?;
        }
        if !self.candidates.is_empty() {
            writeln!(o, "\nWorth caching")?;
            let mut t = vec![row(&["id", "calls", "avg", "with ttl", "cached", "outdated", "would save", "query"])];
            for l in &self.candidates {
                let Some(b) = &l.better else { continue };
                t.push(vec![
                    l.id.clone(),
                    n(l.calls),
                    d(l.avg_ms),
                    ttl(b.ttl_ms),
                    p(b.hit_pct),
                    b.outdated_pct.map_or("?".into(), p),
                    d(b.saves_ms),
                    q(l),
                ]);
            }
            table(o, &t, true);
            commands(o, "If results may be that old:", &self.candidates)?;
        }
        if !self.not_cached.is_empty() {
            writeln!(o, "\nWhy queries could not use the cache")?;
            let mut t = vec![row(&["reason", "queries", "", "database time"])];
            for r in &self.not_cached {
                t.push(vec![why(&r.reason).into(), n(r.queries), p(r.pct), d(r.database_ms)]);
            }
            table(o, &t, false);
        }
        Ok(())
    }
}

fn commands(o: &mut String, head: &str, l: &[Line]) -> std::fmt::Result {
    let c: Vec<&String> = l.iter().filter_map(|l| l.command.as_ref()).collect();
    if !c.is_empty() {
        writeln!(o, "  {head}")?;
        c.iter().try_for_each(|c| writeln!(o, "    {c}"))?;
    }
    Ok(())
}

/// What a person can do about it.
pub fn remedy(reason: &str) -> &'static str {
    match reason {
        "no_rule" => {
            "Add the comment /* sqlcache: ttl=30s */ to the query, or set a rule for its pattern, tables or user."
        }
        "rule_off" => "A rule has ttl 0. Change or remove it if results may be cached.",
        "comment_off" => "The query says that it must not be cached. Remove the comment if it may.",
        "session_off" => "The connection has turned caching off with @sqlcache, or sqlcache.hint in PostgreSQL.",
        "table_limit" => "A table in it has a hard rule with ttl 0. Change that rule if the data may be cached.",
        "nondeterministic" => {
            "Let the application compute the value and pass it, rounded if possible, instead of NOW(). A comment in the query or a rule for its pattern caches it as it is."
        }
        "session_variable" => "Pass values instead of using variables.",
        "calc_found_rows" => "Use a separate SELECT COUNT(*).",
        "multi_statement" => "Send the statements one by one.",
        "tables_unknown" => "Write a comment or a rule for the pattern: table rules cannot be used for this statement.",
        "in_transaction" => "Read outside of the transaction, or allow it with in_transaction = until_write.",
        "rules_unknown" => "FoundationDB did not answer since FunCache was started. It is asked every second.",
        "blocked" => {
            "A rule for its pattern has blocked = true: clients get an error. Change or remove the rule to allow it."
        }
        "session_state" => "Avoid unusual session settings, temporary tables and locks on this connection.",
        _ => "Nothing: a statement like this always goes to the database.",
    }
}

pub fn why(reason: &str) -> &str {
    match reason {
        "not_select" => "not a SELECT",
        "multi_statement" => "several statements in one",
        "locking_read" => "SELECT ... FOR UPDATE or similar",
        "select_into" => "SELECT ... INTO",
        "session_function" => "depends on the connection or has side effects",
        "session_variable" => "uses variables",
        "calc_found_rows" => "SQL_CALC_FOUND_ROWS",
        "unparsed" => "not understood by the proxy",
        "no_rule" => "no rule or comment allows it",
        "rule_off" => "turned off by a rule",
        "comment_off" => "turned off by a comment",
        "session_off" => "turned off for the session",
        "table_limit" => "turned off by a table rule",
        "nondeterministic" => "NOW(), RAND() or similar",
        "no_tables" => "reads no table",
        "tables_unknown" => "tables could not be determined",
        "system_table" => "reads system tables",
        "in_transaction" => "inside a transaction",
        "session_state" => "unusual session state",
        "blocked" => "blocked by a rule",
        "rules_unknown" => "the rules could not be read yet",
        x => x,
    }
}

/// The table of `funcache groups`, or `funcache users`.
pub fn usage_text(v: &Value, users: bool) -> String {
    let list: Vec<&Value> = v.as_array().into_iter().flatten().collect();
    let num = |r: &Value, k: &str| r[k].as_u64().unwrap_or(0);
    let total = |k: &str| list.iter().map(|r| num(r, k)).sum::<u64>();
    let share = |r: &Value, k: &str| p(pct(num(r, k), total(k)));
    // Used, and the limit of this group if it has one.
    let of = |used: String, limit: Option<String>| limit.map_or(used.clone(), |l| format!("{used} of {l}"));
    let mut t = vec![row(&[
        "server group",
        "units",
        "share",
        "queries",
        "from cache",
        "database time",
        "saved",
        "sent",
        "local cache",
        "evicted",
        "shared cache",
        "connections",
        "refused",
    ])];
    for r in &list {
        t.push(vec![
            r["server_group"].as_str().unwrap_or("").into(),
            n(num(r, "request_units")),
            share(r, "request_units"),
            n(num(r, "queries")),
            p(pct(num(r, "from_cache"), num(r, "queries"))),
            d(num(r, "database_ms") as f64),
            d(num(r, "saved_ms") as f64),
            size(num(r, "sent_bytes")),
            of(size(num(r, "local_bytes")), r["local_quota_bytes"].as_u64().map(size)),
            n(num(r, "evicted")),
            r["shared_bytes"].as_u64().map_or("-".into(), |b| of(size(b), r["shared_quota_bytes"].as_u64().map(size))),
            of(
                n(num(r, "connections")
                    + r["connections_quota"].as_u64().map_or(0, |_| num(r, "connections_elsewhere"))),
                r["connections_quota"].as_u64().map(n),
            ),
            n(num(r, "connections_refused")),
        ]);
    }
    // A user can wait because of a limit of the group too.
    if list.iter().any(|r| r["limit"].is_object() || num(r, "waited_ms") > 0) {
        t[0].extend(row(&["limit", "saved up", "waited"]));
        for (row, r) in t[1..].iter_mut().zip(&list) {
            let (l, ms) = (&r["limit"], num(r, "waited_ms"));
            row.extend(match l.is_object() {
                true => [format!("{}/s", n(num(l, "units_per_second"))), n(num(l, "saved_up_units"))],
                false => ["-".into(), "-".into()],
            });
            row.push(if ms > 0 { d(ms as f64) } else { "-".into() });
        }
    }
    if list.iter().any(|r| r["suspended"] == true) {
        t[0].push("state".into());
        for (row, r) in t[1..].iter_mut().zip(&list) {
            row.push(if r["suspended"] == true { "suspended" } else { "" }.into());
        }
    }
    if users {
        t.iter_mut().zip(std::iter::once(None).chain(list.iter().map(Some))).for_each(|(row, r)| {
            row.insert(0, r.map_or("user", |r| r["user"].as_str().unwrap_or("")).into());
        });
    }
    let mut o = String::new();
    table(&mut o, &t, true);
    o += &database_text(&list, users);
    o
}

/// Limits of the database, for those who have some or were affected.
fn database_text(list: &[&Value], users: bool) -> String {
    let counts = ["waited", "refused", "timed_out", "would_wait", "overran"];
    let has = |r: &&&Value| {
        r["database"]["limits"].is_object() || counts.iter().any(|c| r["database"][c].as_u64().unwrap_or(0) > 0)
    };
    let list: Vec<_> = list.iter().filter(has).collect();
    if list.is_empty() {
        return String::new();
    }
    let trial =
        list.iter().any(|r| ["would_wait", "overran"].iter().any(|c| r["database"][c].as_u64().unwrap_or(0) > 0));
    let mut head = if users { row(&["user", "server group"]) } else { row(&["server group"]) };
    head.extend(row(&[
        "running",
        "waiting",
        "queries/s",
        "time/s",
        "longest",
        "waited",
        "for",
        "failed",
        "ended by server",
    ]));
    if trial {
        head.extend(row(&["would wait", "ran too long"]));
    }
    head.push("".into());
    let mut t = vec![head];
    for r in list {
        let (x, l) = (&r["database"], &r["database"]["limits"]);
        let num = |k: &str| x[k].as_u64().unwrap_or(0);
        let or = |v: Option<String>| v.unwrap_or("-".into());
        let mut v = vec![r["server_group"].as_str().unwrap_or("").to_string()];
        if users {
            v.insert(0, r["user"].as_str().unwrap_or("").into());
        }
        v.extend([
            or(l["running"].as_u64().map(|m| format!("{} of {}", n(num("running")), n(m)))),
            or(x["waiting"].as_u64().map(n)),
            or(l["queries_per_second"].as_u64().map(n)),
            or(l["seconds_per_second"].as_f64().map(|s| format!("{s} s"))),
            or(l["timeout_ms"].as_u64().map(|ms| d(ms as f64))),
            n(num("waited")),
            d(num("waited_ms") as f64),
            n(num("refused")),
            n(num("timed_out")),
        ]);
        if trial {
            v.extend([n(num("would_wait")), n(num("overran"))]);
        }
        v.push(if l["trial"] == true { "trial" } else { "" }.into());
        t.push(v);
    }
    let mut o = String::from("\nLimits of the database\n");
    table(&mut o, &t, true);
    o
}

/// The table of `funcache usage`.
pub fn used_text(v: &Value) -> String {
    let list: Vec<&Value> = v.as_array().into_iter().flatten().collect();
    let num = |r: &Value, k: &str| r[k].as_u64().unwrap_or(0);
    let has = |k: &str| list.iter().any(|r| r[k].is_string());
    let first: Vec<_> = [("hour", "hour (UTC)"), ("user", "user"), ("server_group", "server group")]
        .into_iter()
        .filter(|f| has(f.0))
        .collect();
    let mut head: Vec<String> = first.iter().map(|f| f.1.into()).collect();
    head.extend(row(&["units", "queries", "from cache", "database time", "saved", "sent", "waited"]));
    head.extend(row(&["most in shared cache", "most connections", "refused"]));
    let mut t = vec![head];
    for r in &list {
        let mut l: Vec<String> = first.iter().map(|f| r[f.0].as_str().unwrap_or("").into()).collect();
        l.extend([
            n(num(r, "request_units")),
            n(num(r, "queries")),
            p(pct(num(r, "from_cache"), num(r, "queries"))),
            d(num(r, "database_ms") as f64),
            d(num(r, "saved_ms") as f64),
            size(num(r, "sent_bytes")),
            d(num(r, "waited_ms") as f64),
            size(num(r, "max_shared_bytes")),
            n(num(r, "max_connections")),
            n(num(r, "connections_refused")),
        ]);
        t.push(l);
    }
    let mut o = String::new();
    table(&mut o, &t, false);
    o
}

/// The table of `funcache servers`.
pub fn changes_text(v: &Value) -> String {
    let mut o = String::new();
    for g in v.as_array().into_iter().flatten() {
        let num = |k: &str| g[k].as_u64().unwrap_or(0);
        let s = |k: &str| g[k].as_str().unwrap_or("").to_string();
        o += &format!("Server group {}\n", s("server_group"));
        if g["enabled"] != true {
            o += "  Changes in the database are not followed: results stay until their TTL ends. See [invalidation].\n\n";
            continue;
        }
        match g["working"] == true {
            _ if g["by"] == "writes" => {
                o += "  Results end when a write to their tables passes through FunCache. Other changes count when the TTL ends\n"
            }
            true => o += "  Changes are followed: results end when their data changes\n",
            false => {
                let why = g["problem"].as_str().unwrap_or("not connected yet");
                o += &format!("  PROBLEM: changes are not known, results are used for a short time only: {why}\n");
            }
        }
        if !s("read_from").is_empty() {
            o += &format!("  Read from {} by proxy {}\n", s("read_from"), s("read_by_proxy"));
            o += &format!("  {} transactions, {} of log\n", n(num("transactions")), size(num("bytes")));
        }
        for (db, why) in g["databases_not_followed"].as_object().into_iter().flatten() {
            let why = why.as_str().unwrap_or("");
            o += &format!("  NOT FOLLOWED: database {db}, its results are used for a short time only: {why}\n");
        }
        if num("views_of_unknown_content") > 0 && !g["databases_followed"].is_null() {
            o += &format!(
                "  {} views or tables run functions that may read any table, so every change counts for them\n",
                n(num("views_of_unknown_content"))
            );
        } else if num("views_of_unknown_content") > 0 {
            o += &format!(
                "  {} views: the account may not see their definition, so every change counts for them. GRANT SHOW VIEW ON *.*\n",
                n(num("views_of_unknown_content"))
            );
        }
        let all = num("asked_again");
        o += &format!("  {} queries were asked again because of changes", n(all));
        if all > 0 {
            let y: Vec<_> = TTLS_MS
                .iter()
                .map(|t| (ttl(*t), g["asked_again_younger_than"][ttl(*t)].as_u64().unwrap_or(0)))
                .map(|(t, x)| format!("{t}: {}", p(pct(x, all))))
                .collect();
            o += &format!("\n  Results younger than {}", y.join(", "));
        }
        o += "\n\n";
        let rows = g["tables"].as_array().map_or(&[][..], |a| a);
        if !rows.is_empty() {
            let mut t = vec![row(&["table", "changes", "last change", "queries asked again"])];
            for r in rows.iter().take(30) {
                let at = r["changed_at"].as_u64().unwrap_or(0);
                t.push(vec![
                    r["table"].as_str().unwrap_or("").into(),
                    n(r["changes"].as_u64().unwrap_or(0)),
                    format!("{} ago", d(crate::stats::now_ms().saturating_sub(at) as f64)),
                    n(r["spoiled"].as_u64().unwrap_or(0)),
                ]);
            }
            table(&mut o, &t, false);
            o += "\n";
        }
    }
    o.trim_end().to_string() + "\n"
}

pub fn servers_text(v: &Value) -> String {
    let mut t = vec![row(&["server group", "server", "used as", "lag", "sessions", "version", "state"])];
    for r in v.as_array().into_iter().flatten() {
        let s = |v: &Value| v.as_str().unwrap_or("-").to_string();
        let f = &r["state"];
        let state = if let Some(e) = r["error"].as_str() {
            e.into()
        } else if r["monitored"] == false {
            "not monitored".into()
        } else if f.is_null() {
            "not seen yet".into()
        } else {
            let mut v = vec![if f["read_only"] == true { "read-only" } else { "writable" }.to_string()];
            if let Some(m) = f["member"].as_array() {
                v.extend(m.iter().map(|x| s(x).to_lowercase()));
            }
            v.extend(f["galera"].as_bool().map(|g| if g { "synced".into() } else { "not synced".into() }));
            if f["source"].is_object() {
                let on = if f["source"]["running"] == true { "" } else { ", stopped" };
                v.push(format!("replicates from {}{on}", s(&f["source"]["address"])));
            }
            v.join(", ")
        };
        t.push(vec![
            s(&r["server_group"]),
            match r["configured_as"].as_str().filter(|n| r["address"] != *n) {
                Some(n) => format!("{} ({n})", s(&r["address"])),
                None => s(&r["address"]),
            },
            match r["chosen_by"].as_str().filter(|b| *b != crate::writer::SERVERS) {
                Some(b) => format!("{}, chosen by {b}", s(&r["role"])),
                None => s(&r["role"]),
            },
            f["lag_ms"].as_u64().map_or("-".into(), |l| d(l as f64)),
            n(r["sessions"].as_u64().unwrap_or(0)),
            s(&r["version"]),
            cut(&state, 120),
        ]);
    }
    let mut o = String::new();
    table(&mut o, &t, true);
    o
}

/// `funcache mirror`.
pub fn mirror_text(v: &Value) -> String {
    if v["configured"] == false {
        return "Mirroring is not configured. It needs [mirror] with address and user, see docs/mirroring.md.\n".into();
    }
    let (s, i) = (|v: &Value| v.as_str().unwrap_or("-").to_string(), |v: &Value| v.as_u64().unwrap_or(0));
    let mut o = String::new();
    let what = if v["queries"] == "misses" { "SELECTs that run on the database" } else { "all SELECTs" };
    let _ = match v["on"] == true {
        true => writeln!(o, "On: {}% of {what}, on up to {} connections\n", i(&v["percent"]), i(&v["max_connections"])),
        false => writeln!(o, "Off. To start: funcache mirror on\n"),
    };
    let mut t = vec![row(&["server", "connections", "finished", "errors", "average", "version", "state"])];
    for r in v["servers"].as_array().into_iter().flatten() {
        let state = match r["error"].as_str() {
            Some(e) => {
                let ago = now_ms().saturating_sub(i(&r["since"]));
                format!("since {}: {e}", d(ago as f64))
            }
            None if r["version"].is_null() => "not used yet".into(),
            None => "ok".into(),
        };
        t.push(vec![
            s(&r["address"]),
            n(i(&r["connections"])),
            n(i(&r["finished"])),
            n(i(&r["failed"])),
            od(r["avg_ms"].as_f64()),
            s(&r["version"]),
            cut(&state, 160),
        ]);
    }
    table(&mut o, &t, true);
    let _ = writeln!(
        o,
        "\n{} queries finished, {} of them with an error. {} running, {} waiting.",
        n(i(&v["finished"])),
        n(i(&v["failed"])),
        n(i(&v["running"])),
        n(i(&v["waiting"]))
    );
    let t = &v["transactions"];
    if t["mirrored"] == false {
        let _ = writeln!(o, "Each query runs by itself, not in the transaction of the client.");
    }
    if i(&t["open"]) + i(&t["finished"]) > 0 {
        let _ = writeln!(
            o,
            "{} transactions open, {} finished, {} of them failed. On average they lasted {}, the longest {}.",
            n(i(&t["open"])),
            n(i(&t["finished"])),
            n(i(&t["failed"])),
            od(t["avg_ms"].as_f64()),
            od(t["max_ms"].as_f64())
        );
    }
    let list = |v: &Value, name: &dyn Fn(&str) -> &'static str| -> Vec<String> {
        let all = v.as_object().into_iter().flatten().filter(|(_, x)| i(x) > 0);
        all.map(|(k, x)| format!("{} {}", n(i(x)), name(k))).collect()
    };
    let dropped = list(&v["dropped"], &|k| match k {
        "full" => "because mirror.max_memory was used up",
        "late" => "because no connection was free within mirror.max_wait",
        "unreachable" => "because no server could be reached",
        "transaction" => "because their transaction was dropped or its connection lost",
        _ => "because mirroring was switched off",
    });
    let skipped = list(&v["skipped"], &|k| match k {
        "locking_read" => "that lock rows",
        "select_into" => "with INTO",
        "session_function" => "with functions like GET_LOCK() or LAST_INSERT_ID()",
        "variable" => "with variables",
        "temporary_table" => "of temporary tables",
        "session_state" => "of sessions in a state that cannot be repeated",
        "too_long" => "of 16 MB or more",
        "pipeline" => "in pipelines that FunCache only passes on",
        "memory_short" => "while FunCache was short of memory",
        _ => "that were not understood",
    });
    for (head, l) in [("Dropped", dropped), ("Not mirrored on purpose", skipped)] {
        if !l.is_empty() {
            let _ = writeln!(o, "{head}: {}.", l.join(", "));
        }
    }
    if let Some(r) = v["settings_refused"].as_object() {
        let _ = writeln!(o, "\nSettings of sessions that the server refused:");
        r.iter().for_each(|(k, e)| _ = writeln!(o, "  {}\n      {}", cut(k, 200), s(e)));
    }
    let all: Vec<&Value> = v["patterns"].as_array().into_iter().flatten().collect();
    if all.is_empty() {
        return o;
    }
    let mut t = vec![row(&["id", "finished", "errors", "average", "longest", "database", "query"])];
    for r in all.iter().take(30) {
        t.push(vec![
            s(&r["id"]),
            n(i(&r["finished"])),
            n(i(&r["failed"])),
            od(r["avg_ms"].as_f64()),
            od(r["max_ms"].as_f64()),
            od(r["database_avg_ms"].as_f64()),
            cut(&s(&r["text"]).split_whitespace().collect::<Vec<_>>().join(" "), 100),
        ]);
    }
    let _ = writeln!(o, "\nPatterns, with their average time there and, over the same period, on the database:");
    table(&mut o, &t, true);
    if all.len() > 30 {
        let _ = writeln!(o, "  and {} more: --json", all.len() - 30);
    }
    let bad: Vec<_> = all.iter().filter(|r| r["last_error"].is_object()).collect();
    if !bad.is_empty() {
        let _ = writeln!(o, "\nLast error of each pattern that had one:");
    }
    for r in bad.iter().take(20) {
        let e = &r["last_error"];
        let code = match e["code"].as_str() {
            Some(c) => format!("error {c}"),
            None if i(&e["code"]) > 0 => format!("error {}", i(&e["code"])),
            None => "no answer".into(),
        };
        let _ = writeln!(o, "  {}  {code}: {}", s(&r["id"]), e["message"].as_str().unwrap_or(""));
        if let Some(q) = e["example"].as_str() {
            let db = e["database"].as_str().filter(|d| !d.is_empty()).map(|d| format!("USE {d}; ")).unwrap_or_default();
            let _ = writeln!(o, "      {db}{}", cut(&q.split_whitespace().collect::<Vec<_>>().join(" "), 400));
        }
    }
    o
}

/// The table of `funcache queries`.
pub fn queries_text(v: &Value) -> String {
    let four = |v: &Value| match v.as_array() {
        Some(a) => a.iter().map(|x| x.as_f64().map_or("?".into(), |x| format!("{x:.0}"))).collect::<Vec<_>>().join("/"),
        None => "-".into(),
    };
    let f = |v: &Value| v.as_f64().unwrap_or(0.0);
    let mut t = vec![row(&[
        "id",
        "calls",
        "hit%",
        "avg",
        "saved",
        "hit% if 1s/10s/1m/10m",
        "outdated%",
        "refreshes",
        "unused",
        "cache",
        "query",
    ])];
    for r in v.as_array().into_iter().flatten() {
        let int = |k: &str| n(r[k].as_u64().unwrap_or(0));
        let mut cache: String = match (r["rule"]["ttl"].as_str(), r["not_cached"].as_str(), r["ttl_ms"].as_u64()) {
            (Some(t), ..) => format!("rule {t}"),
            (None, None, Some(t)) if t > 0 => ttl(t),
            (None, Some(why), _) => why.into(),
            _ => "-".into(),
        };
        if let Some(n) = r["rule"]["database_running"].as_u64() {
            cache += &format!(", {n} at once");
        }
        if let Some(t) = r["rule"]["database_timeout"].as_str() {
            cache += &format!(", runs up to {t}");
        }
        t.push(vec![
            r["id"].as_str().unwrap_or("").into(),
            int("calls"),
            format!("{:.1}", f(&r["hit_pct"])),
            d(f(&r["avg_ms"])),
            d(f(&r["saved_ms"])),
            four(&r["would_hit_pct"]),
            if r["would_hit_pct"].is_null() { "-".into() } else { four(&r["outdated_pct"]) },
            int("refresh"),
            int("refresh_unused"),
            cache,
            cut(r["text"].as_str().unwrap_or(""), 90),
        ]);
    }
    let mut o = String::new();
    table(&mut o, &t, true);
    o
}

#[cfg(test)]
mod tests {
    use super::*;

    fn at(min: u64, calls: u64) -> Slice {
        let c = Counts { calls, ..Default::default() };
        let totals = TotalCounts { queries: calls, ..Default::default() };
        Slice { from: 0, to: min * 60_000, totals, queries: [(7, c)].into(), ..Default::default() }
    }

    #[test]
    fn history() {
        let h = History::default();
        for m in 1..=2000u64 {
            h.push(at(m, m * 10));
        }
        {
            let i = h.0.lock();
            assert_eq!(i.minutes.len(), MINUTES);
            assert!((130..=146).contains(&i.long.len()), "{}", i.long.len());
        }
        let now = 2001;
        let s = h.since(at(now, now * 10 + 5), (now - 10) * 60_000);
        assert_eq!((s.totals.queries, s.queries[&7].calls, s.to - s.from), (105, 105, 600_000));
        let s = h.since(at(now, now * 10 + 5), (now - 600) * 60_000);
        assert!((5_900..=6_200).contains(&s.totals.queries), "{}", s.totals.queries);
    }

    #[test]
    fn advice() {
        let row = |id: &str, why: Option<&str>, ttl_ms, c| Row {
            id: id.into(),
            text: format!("select {id}"),
            not_cached: why.map(String::from),
            ttl_ms,
            c,
            ..Default::default()
        };
        assert!(No::ALL.iter().all(|n| why(&n.name()) != n.name()));
        let ms = 1000;
        let good = Counts {
            calls: 100,
            hit_local: 90,
            miss: 10,
            backend_us: 10 * ms,
            saved_us: 90 * ms,
            ..Default::default()
        };
        let weak = Counts {
            calls: 100,
            hit_local: 1,
            miss: 99,
            sampled: 100,
            would_hit: [0, 2, 70, 80],
            ..Default::default()
        };
        let new = Counts {
            calls: 1000,
            backend_us: 5000 * ms,
            sampled: 1000,
            would_hit: [100, 850, 900, 950],
            checked: [100, 850, 900, 950],
            outdated: [0, 10, 20, 500],
            ..Default::default()
        };
        let once = Counts { calls: 1000, backend_us: 5000 * ms, sampled: 1000, ..Default::default() };
        let busy = Counts { calls: 50, miss: 40, changed: 40, changed_age: [5, 30, 40, 40], ..Default::default() };
        let waste = Counts {
            hit_local: 2,
            miss: 1,
            calls: 3,
            refresh: 30,
            refresh_used: 5,
            refresh_unused: 25,
            refresh_used_us: 5 * ms,
            refresh_unused_us: 25 * ms,
            ..Default::default()
        };
        let totals = TotalCounts {
            queries: 2203,
            hit_local: 93,
            miss: 110,
            bypass: 2000,
            backend_us: 2_010 * ms,
            saved_us: 90 * ms,
            refresh: 30,
            refresh_used: 5,
            refresh_unused: 25,
            refresh_used_us: 5 * ms,
            refresh_unused_us: 25 * ms,
            early_miss: 20,
            evicted: 50,
            ..Default::default()
        };
        let s = Slice { from: 0, to: 60_000, totals, ..Default::default() };
        let r = make(
            &s,
            vec![
                row("good", None, 10_000, good),
                row("weak", None, 1_000, weak),
                row("new", Some("no_rule"), 0, new),
                row("once", Some("no_rule"), 0, once),
                row("waste", None, 5_000, waste),
                row("busy", None, 60_000, busy),
            ],
            (1, 1, 1),
            None,
            true,
        );
        let ids = |l: &[Line]| l.iter().map(|l| l.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids(&r.works), ["good"]);
        assert_eq!(ids(&r.weak), ["weak"]);
        assert_eq!(ids(&r.changing), ["busy"]);
        assert_eq!(r.changing[0].command.as_deref(), Some("funcache set query busy --ttl 1m --min-ttl 10s"));
        assert_eq!(r.weak[0].command.as_deref(), Some("funcache set query weak --ttl 1m"));
        assert_eq!(ids(&r.candidates), ["new"]);
        assert_eq!(r.candidates[0].command.as_deref(), Some("funcache set query new --ttl 10s"));
        assert_eq!(ids(&r.wasted_refreshes), ["waste"]);
        assert_eq!(
            r.wasted_refreshes[0].command.as_deref(),
            Some("funcache set query waste --ttl 5s --prefetch false")
        );
        assert_eq!(r.advice.len(), 2, "{:?}", r.advice);
        let t = r.text();
        assert!(t.contains("4.2% of 2,203 queries") && t.contains("Unused: 25 (83.3%)"), "{t}");
    }

    #[test]
    fn units() {
        assert_eq!((n(1_234_567), n(12)), ("1,234,567".into(), "12".into()));
        assert_eq!((ttl(1500), ttl(60_000), ttl(90_000)), ("1500ms".into(), "1m".into(), "90s".into()));
        assert_eq!((d(-2_500.0), size(1536)), ("-2.5 s".into(), "2 KB".into()));
    }
}
