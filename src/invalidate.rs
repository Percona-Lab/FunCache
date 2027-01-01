//! Finding out that cached results are out of date, by following the binary log of a server group.
//!
//! One proxy reads the log. It gives every batch of changes a number and tells the other proxies through FoundationDB.
//! A result remembers the number that was current when its query started: it is outdated if one of its tables
//! changed after that. Numbers instead of times, because clocks differ and queries take a while.

use crate::app::App;
use crate::binlog::{Batch, Changed, GtidSet, Position, Reader};
use crate::cache::{Entry, Times};
use crate::config::Config;
use crate::keys::{self, MAX_KEYS, Pin};
use crate::log_in;
use crate::mysql::backend::{BackConn, rows};
use crate::mysql::wire::{frame, parse_error};
use crate::policy::Mins;
use crate::rows::{Primary, class_of};
use crate::sql;
use crate::stats::{Stripes, now_ms};
use crate::topology::Server;
use anyhow::{Context, Result, anyhow, bail, ensure};
use arc_swap::ArcSwapOption;
use dashmap::DashMap;
use futures_util::future::OptionFuture;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::*};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Before the name of a user, in place of a table: the user may have lost privileges.
pub const USER: &str = "\u{1}user:";
/// In place of a table: everything.
pub const ALL: &str = "*";
/// Without a sign that all changes are known for this long, results are trusted for `fallback_ttl` only.
pub const LATE: Duration = Duration::from_secs(5);
/// So long can a change be in the log before others see it. Then look at everything again.
pub const VISIBLE: Duration = Duration::from_secs(30);
/// Between the name of a table or collection and a hash of the key of a row or document in it: only this one has changed.
/// The key of a table is described after the hash. See `crate::keys`.
pub const DOC: char = '\u{2}';
/// More tables than this are not listed one by one.
pub const MAX_LIST: usize = 500;
const MAX_TABLES: usize = 100_000;
/// Look for the primary keys of so many tables at once.
const LOOK: usize = 20;

/// The reader tells this about once per second, and also what is wrong.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(default)]
pub struct Beat {
    /// Counts the times that everything up to the present had been read.
    pub n: u64,
    pub node: String,
    pub server: String,
    pub position: String,
    pub problem: Option<String>,
    /// The server does not let the account in.
    pub no_login: bool,
    /// Views whose definition the account may not see: any change of data counts as a change of them.
    pub unknown_views: u64,
    /// PostgreSQL: the databases whose changes are known, in lower case. None = all.
    pub databases: Option<Vec<String>>,
    /// The others, and why.
    pub missing: BTreeMap<String, String>,
    /// PostgreSQL: increases when tables, functions and the like were defined anew.
    pub definitions: u64,
    pub transactions: u64,
    pub bytes: u64,
}

/// What a proxy learns from the shared state.
pub struct News {
    pub seq: u64,
    /// Number and tables of each batch.
    pub marks: Vec<(u64, Vec<String>)>,
    pub beat: Option<Vec<u8>>,
}

#[derive(Default)]
struct Mark {
    /// Number of the last change.
    seq: u64,
    changes: u64,
    at: u64,
    /// Cached results that could not be used because of it.
    spoiled: u64,
    /// When a client of this proxy last wrote to it. Only with `invalidation.writes`.
    written: u64,
    /// Number of the last change that is not about single rows or documents.
    whole: u64,
    docs: Option<Box<Docs>>,
}

/// Changed rows or documents, by a hash of their key, and the number of the last change.
#[derive(Default)]
struct Docs {
    /// What the key looks like. Empty for the `_id` of MongoDB.
    desc: Box<str>,
    seqs: HashMap<u64, u64>,
    /// Of changes up to this number, the rows are not known any more.
    since: u64,
}

impl Mark {
    /// Has anything changed after `pos` that this query reads? `pin`: the query, if it is about single rows.
    fn concerns(&self, pos: u64, pin: Option<Pin>) -> bool {
        if self.seq <= pos {
            return false;
        }
        let (Some(q), Some(d)) = (pin, &self.docs) else { return true };
        if self.whole > pos || d.since > pos {
            return true;
        }
        let ids = match &*d.desc {
            "" => Some(crate::mongo::shape::documents(q.sql)).filter(|i| !i.is_empty()),
            desc => keys::asked(&q, desc),
        };
        ids.is_none_or(|ids| ids.iter().any(|i| d.seqs.get(i).is_some_and(|s| *s > pos)))
    }
    fn mark(&mut self, seq: u64, doc: Option<(u64, &str)>) {
        match doc {
            None => self.whole = self.whole.max(seq),
            Some((i, desc)) => {
                let d = self.docs.get_or_insert_default();
                let full = d.seqs.len() >= MAX_KEYS && !d.seqs.contains_key(&i);
                if full || *d.desc != *desc {
                    // Those of the same batch as the last change may still come.
                    **d = Docs { desc: desc.into(), since: self.seq, seqs: HashMap::new() };
                }
                let s = d.seqs.entry(i).or_default();
                *s = seq.max(*s);
            }
        }
        self.seq = self.seq.max(seq);
    }
}

#[derive(Serialize)]
pub struct TableChanges {
    pub table: String,
    /// Batches with changes of this table since the start of the proxy.
    pub changes: u64,
    pub changed_at: u64,
    /// Queries that went to the database because of them.
    pub spoiled: u64,
}

/// Why a result can't be used.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Old {
    /// Its age, and which of its tables, if one can be named.
    Changed(u64, Option<usize>),
    /// Older than `fallback_ttl` while changes are not known.
    Unconfirmed,
    /// The user may not be allowed to see it any more.
    Revoked,
}

/// What was known of a user's privileges at the login of a session. Sessions of the same period have the same.
#[derive(Clone, Copy, Default)]
pub struct Joined {
    pub pos: u64,
    pub period: u64,
}

/// The changes of one server group.
pub struct Changes {
    stats: Arc<Stripes>,
    /// Do results end when their data changes?
    on: AtomicBool,
    /// Only the writes that pass through FunCache are known.
    writes: AtomicBool,
    /// Without other proxies that tell their changes, and ours.
    alone: bool,
    /// When a client of this proxy last wrote to any table, and to one that is not known.
    written: AtomicU64,
    written_all: AtomicU64,
    /// Tables that the other proxies have to hear of.
    news: Mutex<BTreeSet<String>>,
    tell: Notify,
    min_ttl: AtomicU64,
    fallback: AtomicU64,
    /// All changes up to this number are in `tables`.
    seq: AtomicU64,
    all: AtomicU64,
    tables: DashMap<String, Mark>,
    /// Users that may have lost privileges: with which number, and when.
    users: DashMap<String, (u64, u64)>,
    any_user: AtomicBool,
    /// Counts the times that somebody may have lost privileges.
    lost: AtomicU64,
    /// The latest number that was removed from `users`.
    forgotten: AtomicU64,
    /// When the numbers were reached.
    times: Mutex<VecDeque<(u64, u64)>>,
    working: AtomicBool,
    /// When `beat.n` changed last.
    confirmed: Mutex<Option<Instant>>,
    beat: Mutex<Beat>,
    /// `beat.databases`, each with a dot at the end.
    databases: ArcSwapOption<Vec<String>>,
}

impl Changes {
    pub fn new(cfg: &Config, stats: Arc<Stripes>) -> Self {
        let i = &cfg.invalidation;
        Changes {
            stats,
            on: AtomicBool::new(i.enabled || i.writes),
            writes: AtomicBool::new(i.writes),
            alone: cfg.fdb.cluster_file.is_none(),
            written: AtomicU64::new(0),
            written_all: AtomicU64::new(0),
            news: Default::default(),
            tell: Default::default(),
            min_ttl: AtomicU64::new(i.min_ttl.0),
            fallback: AtomicU64::new(i.fallback_ttl.0),
            seq: AtomicU64::new(0),
            all: AtomicU64::new(0),
            tables: Default::default(),
            users: Default::default(),
            any_user: AtomicBool::new(false),
            lost: AtomicU64::new(0),
            forgotten: AtomicU64::new(0),
            times: Default::default(),
            working: AtomicBool::new(false),
            confirmed: Default::default(),
            beat: Default::default(),
            databases: Default::default(),
        }
    }

    pub fn on(&self) -> bool {
        self.on.load(Relaxed)
    }
    pub fn writes(&self) -> bool {
        self.writes.load(Relaxed)
    }
    pub fn min_ttl(&self) -> u64 {
        self.min_ttl.load(Relaxed)
    }
    /// Other settings, while it runs. What was stored before did not follow changes in the same way, so it must not be
    /// used any more: the caller removes it where it can.
    pub fn set(&self, i: &crate::config::Invalidation) {
        self.min_ttl.store(i.min_ttl.0, Relaxed);
        self.fallback.store(i.fallback_ttl.0, Relaxed);
        if (self.on(), self.writes()) == (i.enabled || i.writes, i.writes) {
            return;
        }
        let now = now_ms();
        self.written_all.fetch_max(now, Relaxed);
        self.written.fetch_max(now, Release);
        self.working.store(false, Relaxed);
        *self.confirmed.lock() = None;
        self.writes.store(i.writes, Relaxed);
        self.on.store(i.enabled || i.writes, Release);
    }

    /// Do results end with changes?
    pub fn ends_results(&self) -> bool {
        self.on() || self.writes()
    }
    /// For a query that starts now, on data from this time: the changes that it sees for sure.
    pub fn position(&self, created: u64, behind_ms: u64) -> u64 {
        if !self.on() {
            return 0;
        }
        if behind_ms == 0 {
            return self.seq.load(Acquire);
        }
        let t = self.times.lock();
        let i = t.partition_point(|x| x.0 < created);
        if i > 0 { t[i - 1].1 } else { 0 }
    }

    /// Does a result still show the data as it is, or as old as is accepted?
    /// `pin`: see `Mark::concerns`.
    pub fn check(&self, s: &Times, user: &str, tables: &[String], mins: &Mins, pin: Option<Pin>) -> Result<(), Old> {
        if !self.on() {
            return Ok(());
        }
        self.allowed(user, s.pos)?;
        let age = now_ms().saturating_sub(s.created);
        self.changed(s, age, tables, mins, pin)?;
        self.confirmed(age, tables, mins)
    }
    /// The same for a result in local memory, which remembers what has been checked.
    pub fn check_entry(&self, e: &Entry, user: &str, tables: &[String], mins: &Mins) -> Result<(), Old> {
        if !self.on() {
            return Ok(());
        }
        // Not remembered: others may share the result.
        self.allowed(user, e.s.pos)?;
        let seq = self.seq.load(Acquire);
        let done = e.checked.load(Relaxed) >= seq && !self.written_since(&e.s);
        if done && self.follows(tables, mins) {
            return Ok(());
        }
        let age = now_ms().saturating_sub(e.s.created);
        if !done {
            // What has been looked at before does not count again.
            let s = Times { pos: e.s.pos.max(e.checked.load(Relaxed)), ..e.s };
            self.changed(&s, age, tables, mins, e.pin())?;
            // Accepted for its age only: look again next time.
            if self.changed(&s, u64::MAX, tables, mins, e.pin()).is_ok() {
                e.checked.store(seq, Relaxed);
            }
        }
        self.confirmed(age, tables, mins)
    }
    /// Is there any change that will count sooner or later?
    pub fn any(&self, e: &Entry) -> bool {
        let s = Times { pos: e.s.pos.max(e.checked.load(Relaxed)), ..e.s };
        self.on() && self.changed(&s, u64::MAX, e.spec.tables(), &e.spec.mins, e.pin()).is_err()
    }
    /// Has the user kept all privileges since? Otherwise the server has to decide again.
    pub fn allowed(&self, user: &str, pos: u64) -> Result<(), Old> {
        let lost = self.any_user.load(Acquire) && self.users.get(user).is_some_and(|u| u.0 > pos);
        if lost { Err(Old::Revoked) } else { Ok(()) }
    }
    pub fn lost(&self) -> u64 {
        self.lost.load(Acquire)
    }
    /// Before a login.
    pub fn joining(&self, user: &str) -> Joined {
        let mark = self.users.get(user).map_or(0, |u| u.0);
        Joined { pos: self.seq(), period: mark.max(self.forgotten.load(Relaxed)) }
    }
    /// May a session have privileges that the user has lost since the login? MySQL reads the global ones only then, and
    /// MariaDB lets a session keep the role that it uses.
    pub fn outdated(&self, user: &str, j: &Joined) -> bool {
        self.users.get(user).map_or(self.forgotten.load(Relaxed), |u| u.0) > j.pos
    }

    /// Are all changes of these tables known? They are all in the same database, unless it is MySQL.
    fn follows(&self, tables: &[String], mins: &Mins) -> bool {
        self.writes()
            || self.working.load(Relaxed)
                && self.databases.load().as_ref().is_none_or(|d| match tables.first() {
                    Some(t) => d.iter().any(|d| t.starts_with(d.as_str())),
                    None => !mins.unknown,
                })
    }
    fn confirmed(&self, age: u64, tables: &[String], mins: &Mins) -> Result<(), Old> {
        let ok = self.follows(tables, mins) || age < self.fallback.load(Relaxed).max(mins.least);
        if ok { Ok(()) } else { Err(Old::Unconfirmed) }
    }
    /// Has a client of this proxy written anything since the query started?
    fn written_since(&self, s: &Times) -> bool {
        self.writes() && self.written.load(Acquire) >= s.created
    }
    fn changed(&self, s: &Times, age: u64, tables: &[String], mins: &Mins, pin: Option<Pin>) -> Result<(), Old> {
        let (pos, created) = (s.pos, s.created);
        if pos >= self.seq.load(Acquire) && !self.written_since(s) {
            return Ok(());
        }
        // Without knowing its tables, every change counts.
        if age >= mins.least
            && (mins.unknown || self.all.load(Relaxed) > pos || self.written_all.load(Relaxed) >= created)
        {
            return Err(Old::Changed(age, None));
        }
        for (i, t) in tables.iter().enumerate() {
            if age >= mins.each[i] && self.tables.get(t).is_some_and(|m| m.concerns(pos, pin) || m.written >= created) {
                return Err(Old::Changed(age, Some(i)));
            }
        }
        Ok(())
    }
    /// A client has written to this table, None = to any: older results end here, at once.
    pub fn stamp(&self, table: Option<&str>) {
        if !self.writes() {
            return;
        }
        let now = now_ms();
        match table {
            Some(t) if self.tables.len() < MAX_TABLES || self.tables.contains_key(t) => {
                let mut m = self.tables.entry(t.into()).or_default();
                // Another writer may have been faster since `now`.
                m.written = m.written.max(now);
            }
            _ => drop(self.written_all.fetch_max(now, Relaxed)),
        }
        self.written.fetch_max(now, Release);
    }
    /// The same when it is done and visible, also for the other proxies.
    pub fn wrote(&self, table: Option<&str>) {
        if !self.writes() {
            return;
        }
        self.stamp(table);
        if self.alone {
            if let Some(mut m) = table.and_then(|t| self.tables.get_mut(t)) {
                (m.changes, m.at) = (m.changes + 1, now_ms());
            }
            return;
        }
        let mut n = self.news.lock();
        if n.insert(table.unwrap_or(ALL).into()) && n.len() == 1 {
            self.tell.notify_one();
        }
    }
    /// A query went to the server because of a change of this table.
    pub fn spoiled(&self, table: &str) {
        if let Some(mut m) = self.tables.get_mut(table) {
            m.spoiled += 1;
        }
    }

    fn apply(&self, news: News) {
        let now = now_ms();
        for (seq, tables) in &news.marks {
            for t in tables {
                if let Some(u) = t.strip_prefix(USER) {
                    // Results do not live longer. There can be many accounts that exist for an hour only.
                    if self.users.len() >= 1_000 && self.users.len().is_power_of_two() {
                        self.users.retain(|_, x| {
                            let keep = x.1 + crate::policy::MAX_TTL_MS > now;
                            if !keep {
                                self.forgotten.fetch_max(x.0, Relaxed);
                            }
                            keep
                        });
                    }
                    let mut x = self.users.entry(u.into()).or_default();
                    *x = (x.0.max(*seq), now);
                    self.any_user.store(true, Release);
                    self.lost.fetch_add(1, Release);
                    continue;
                }
                let (t, doc) = match t.split_once(DOC) {
                    Some((t, i)) => {
                        let (hash, desc) = i.split_at_checked(16).unwrap_or((i, ""));
                        (t, u64::from_str_radix(hash, 16).ok().map(|h| (h, desc)))
                    }
                    None => (t.as_str(), None),
                };
                self.stats.trace.changed(t, false);
                if t == ALL || self.tables.len() >= MAX_TABLES && !self.tables.contains_key(t) {
                    self.all.fetch_max(*seq, Relaxed);
                } else {
                    let mut m = self.tables.entry(t.into()).or_default();
                    m.mark(*seq, doc);
                    (m.changes, m.at) = (m.changes + 1, now);
                }
            }
        }
        if news.seq != self.seq.load(Relaxed) {
            // The last step: whoever sees the number finds its marks.
            self.seq.store(news.seq, Release);
            let mut t = self.times.lock();
            // Of many within a moment, the first and the last are enough: data from between looks older than it is.
            if t.len() >= 2 && t[t.len() - 2].0 + 100 > now {
                t.pop_back();
            }
            t.push_back((now, news.seq));
            if t.len() > 6_000 {
                t.pop_front();
            }
        }
        if let Some(b) = news.beat.and_then(|b| serde_json::from_slice::<Beat>(&b).ok()) {
            let mut old = self.beat.lock();
            // The first beat of a reader can be from long ago.
            if b.node == old.node && b.n != old.n {
                *self.confirmed.lock() = Some(Instant::now());
            }
            if b.databases != old.databases {
                let dots = |d: &Vec<String>| Arc::new(d.iter().map(|d| format!("{d}.")).collect());
                self.databases.store(b.databases.as_ref().map(dots));
            }
            *old = b;
        }
    }
    fn tick(&self, group: &str) {
        if self.writes() {
            return;
        }
        let ok = self.confirmed.lock().is_some_and(|t| t.elapsed() < LATE);
        if ok != self.working.swap(ok, Relaxed) {
            if ok {
                tracing::info!("{group}: following changes in the database");
            } else {
                let why = self.beat.lock().problem.clone().unwrap_or("no news from the reader".into());
                let ttl = crate::policy::duration(self.fallback.load(Relaxed));
                tracing::warn!("{group}: changes in the database are not known, using a TTL of {ttl}: {why}");
            }
        }
    }
    /// How changes are found.
    pub fn by(&self) -> Option<&'static str> {
        self.on().then_some(if self.writes() { "writes" } else { "log" })
    }
    pub fn working(&self) -> bool {
        self.on() && (self.writes() || self.working.load(Relaxed))
    }
    pub fn beat(&self) -> Beat {
        self.beat.lock().clone()
    }
    pub fn seq(&self) -> u64 {
        self.seq.load(Relaxed)
    }
    /// ms since everything was known.
    pub fn delay_ms(&self) -> Option<u64> {
        self.confirmed.lock().map(|t| t.elapsed().as_millis() as u64)
    }
    /// Tables that changed, those that cost most first.
    pub fn list(&self, n: usize) -> Vec<TableChanges> {
        let one = |m: dashmap::mapref::multiple::RefMulti<String, Mark>| TableChanges {
            table: m.key().clone(),
            changes: m.changes,
            changed_at: m.at,
            spoiled: m.spoiled,
        };
        let mut v: Vec<_> = self.tables.iter().map(one).collect();
        v.sort_by_key(|t| std::cmp::Reverse((t.spoiled, t.changes)));
        v.truncate(n);
        v
    }
}

/// Up to where all changes have been announced. The next reader continues here.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Place {
    /// Identifies the server.
    server: String,
    pos: Position,
    /// How often somebody had reset something on the server.
    #[serde(default)]
    resets: u64,
}

/// Take in what is new.
fn learn(app: &App, news: News) {
    let b = news.beat.as_ref().and_then(|b| serde_json::from_slice::<Beat>(b).ok());
    let old = app.changes.beat();
    // Before the numbers count: queries from then on must not use old knowledge.
    if b.is_some_and(|b| (&b.node, b.definitions) != (&old.node, old.definitions)) {
        app.functions.forget();
    }
    for u in news.marks.iter().flat_map(|m| &m.1).filter_map(|t| t.strip_prefix(USER)) {
        tracing::debug!("{}: user {u} may have lost privileges: cached results end", app.cfg.cluster);
        if let Some(g) = app.policy.load().group(u) {
            tracing::warn!(
                "{}: user {u} may have lost privileges, but shares results with the group {g}. If its members do not have \
                 the same privileges any more, change the rule",
                app.cfg.cluster
            );
        }
    }
    if news.marks.iter().any(|m| m.1.iter().any(|t| t == ALL)) {
        tracing::debug!("{}: anything may have changed: all cached results end", app.cfg.cluster);
    }
    app.changes.apply(news);
}

/// The tasks that `start` starts.
const FOLLOW: &str = "changes";
/// For other settings, or because the group is gone.
pub async fn stop(app: &App) {
    app.end_tasks(FOLLOW);
    // Only if it is ours.
    if let Some(Err(e)) = OptionFuture::from(app.state.as_ref().map(|s| s.resign())).await {
        tracing::debug!("giving up reading the log: {e:#}");
    }
}

/// Follow the changes, and be the one who reads the log if nobody else does.
pub fn start(app: &Arc<App>) {
    if !app.changes.on() || app.changes.writes() && app.state.is_none() {
        return;
    }
    let a = app.clone();
    app.spawn(FOLLOW, async move {
        let name = a.cfg.cluster.clone();
        loop {
            match &a.state {
                Some(s) => match s.follow(a.changes.seq()).await {
                    Ok((news, w)) => {
                        learn(&a, news);
                        a.changes.tick(&name);
                        let _ = tokio::time::timeout(Duration::from_secs(1), w).await;
                    }
                    Err(e) => {
                        tracing::debug!("{name}: reading changes: {e:#}");
                        a.changes.tick(&name);
                        tokio::time::sleep(Duration::from_millis(500)).await;
                    }
                },
                None => {
                    tokio::time::sleep(Duration::from_millis(500)).await;
                    a.changes.tick(&name);
                }
            }
        }
    });
    let a = app.clone();
    if app.changes.writes() {
        app.spawn(FOLLOW, tell(a));
        return;
    }
    app.spawn(FOLLOW, async move {
        let mut stopping = a.common.ending.stopping.subscribe();
        let read = async {
            loop {
                let ours = match &a.state {
                    Some(s) => s.lead().await.unwrap_or(false),
                    None => true,
                };
                if ours {
                    Announcer::new(&a).run().await;
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        };
        let Some(s) = &a.state else { return read.await };
        tokio::select! {
            _ = read => {}
            _ = stopping.wait_for(|s| *s) => {}
        }
        // Sessions may go on here for a while. Another proxy reads the log for them.
        if let Err(e) = s.resign().await {
            tracing::debug!("giving up reading the log: {e:#}");
        }
    });
}

/// Tell the other proxies what the clients of this one have written. What comes while FoundationDB is busy with one
/// batch goes into the next, so there are as many as it can take.
async fn tell(app: Arc<App>) {
    let (c, Some(state)) = (&app.changes, &app.state) else { return };
    loop {
        c.tell.notified().await;
        let mut tables: Vec<String> = std::mem::take(&mut *c.news.lock()).into_iter().collect();
        if tables.len() > MAX_LIST || tables.iter().any(|t| t == ALL) {
            tables = vec![ALL.into()];
        }
        while let Err(e) = state.announce_writes(&tables).await {
            tracing::debug!("{}: telling others about writes: {e:#}", app.cfg.cluster);
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

pub struct Abort<T>(pub tokio::task::JoinHandle<T>);
impl<T> Drop for Abort<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// The one proxy that reads the log and tells the others.
pub struct Announcer {
    pub app: Arc<App>,
    pub beat: Beat,
    /// None = unknown: what is cached can't be trusted.
    pub place: Option<Place>,
    /// Set before a login: the server, and its connections so far.
    pub login: Option<(Arc<Server>, u64)>,
    _renew: Option<Abort<()>>,
}

/// Another proxy has taken over.
#[derive(Debug)]
struct Lost;
/// The saved position is of no use here.
#[derive(Debug)]
struct Reset(String);
impl std::error::Error for Lost {}
impl std::error::Error for Reset {}
impl std::fmt::Display for Lost {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("another proxy follows the changes now")
    }
}
impl std::fmt::Display for Reset {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl Announcer {
    fn new(app: &Arc<App>) -> Self {
        let renew = app.state.clone().map(|s| {
            Abort(tokio::spawn(async move {
                loop {
                    tokio::time::sleep(Duration::from_secs(1)).await;
                    let _ = s.lead().await;
                }
            }))
        });
        let beat = Beat { n: app.changes.beat().n, node: app.node.clone(), ..Default::default() };
        Announcer { app: app.clone(), beat, place: None, login: None, _renew: renew }
    }

    pub fn logs_in(&mut self, s: &Arc<Server>) {
        self.login = Some((s.clone(), s.connects.load(Relaxed)));
    }

    async fn run(mut self) {
        if let Some(s) = &self.app.state {
            match s.reader_place().await {
                Ok(p) => self.place = p.and_then(|p| serde_json::from_slice(&p).ok()),
                Err(_) => return,
            }
        }
        loop {
            let started = Instant::now();
            let Err(e) = self.read().await;
            if e.is::<Lost>() {
                return;
            }
            if e.is::<Reset>() {
                self.place = None;
            }
            let why = format!("{e:#}");
            // It answered, but did not let us in.
            let refused = |(s, n): (Arc<Server>, u64)| s.connects.load(Relaxed) > n;
            self.beat.no_login = self.login.take().is_some_and(refused);
            if self.beat.problem.as_ref() != Some(&why) {
                tracing::warn!("{}: following changes: {why}", self.app.cfg.cluster);
            }
            self.beat.problem = Some(why);
            if self.announce(vec![]).await.is_err_and(|e| e.is::<Lost>()) {
                return;
            }
            // Often a failover: look again soon, but not all the time.
            let pause = if started.elapsed() > Duration::from_secs(10) { 100 } else { 1_000 };
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
    }

    /// Tell all proxies which tables changed, that we are alive, and how far we are.
    pub async fn announce(&self, tables: Vec<String>) -> Result<()> {
        let tables = if tables.len() > MAX_LIST { vec![ALL.to_string()] } else { tables };
        let beat = serde_json::to_vec(&self.beat)?;
        if let Some(s) = &self.app.state {
            let place = self.place.as_ref().map(serde_json::to_vec).transpose()?;
            // A lost change would never be found again.
            let mut left = 20;
            return loop {
                match s.announce(&tables, place.as_deref(), &beat).await {
                    Ok(true) => break Ok(()),
                    Ok(false) => break Err(Lost.into()),
                    Err(e) if left == 0 => break Err(e.context("announcing changes")),
                    Err(_) => left -= 1,
                }
                tokio::time::sleep(Duration::from_millis(250)).await;
            };
        }
        let c = &self.app.changes;
        let seq = c.seq() + !tables.is_empty() as u64;
        learn(&self.app, News { seq, marks: vec![(seq, tables)], beat: Some(beat) });
        c.tick(&self.app.cfg.cluster);
        Ok(())
    }

    /// Follow the log of the primary until something goes wrong.
    async fn read(&mut self) -> Result<std::convert::Infallible> {
        let app = self.app.clone();
        if app.postgresql() {
            return crate::pgsql::changes::read(self).await;
        }
        if app.mongodb() {
            return crate::mongo::changes::read(self).await;
        }
        let mut servers = app.backend.servers.view.subscribe();
        let server = app.backend.servers.primary(Duration::from_secs(5)).await?;
        let account = app.cfg.invalidation_account(server.named());
        let login = async || {
            let l = async { log_in!(account, |u, p| app.backend.login(&server, u, p, 0).await) };
            tokio::time::timeout(Duration::from_secs(20), l).await.map_err(|_| anyhow!("no answer to the login"))?
        };
        self.logs_in(&server);
        let mut side = login().await?;
        self.login = None;
        let kind = Kind::find(&mut side, &server).await?;
        let mut dump = login().await?;
        // Nothing between this and asking for the log: after a reset, the server would leave out changes with numbers that we
        // say we know.
        let (now, end) = kind.position(&mut side).await?;
        let known = self.place.as_ref().filter(|p| {
            // Without GTIDs, and on Galera with MariaDB, positions mean something on one server only.
            now.reached(&p.pos) && if p.server == kind.id { p.resets == kind.resets } else { !kind.local }
        });
        let start = known.map_or(&now, |p| &p.pos).clone();
        let reset = known.is_none();
        kind.ask(&mut dump, &start).await?;
        let mut catalog = Catalog::load(&mut side).await?;
        let mut roles = Roles::load(&mut side).await;
        self.beat.unknown_views = catalog.blind.len() as u64;
        self.beat.server = server.address.clone();

        let shared = Arc::new((Mutex::new((Reader::new(start.clone()), Batch::default())), Notify::new()));
        let mut stream = Abort(tokio::spawn(stream(dump, shared.clone())));

        // Announced again later: a change can be in the log before others see it. (when, tables, position)
        let mut again: VecDeque<(Instant, Vec<String>, Position)> = VecDeque::new();
        let place = |pos: &Position| Some(Place { server: kind.id.clone(), pos: pos.clone(), resets: kind.resets });
        if reset {
            tracing::info!(
                server = server.address,
                "{}: following the binary log of {} from now on",
                app.cfg.cluster,
                server.address
            );
            let b = Batch { end, ..Default::default() };
            kind.wait_visible(&mut side, &b).await?;
            again.extend(kind.margins.iter().map(|m| (Instant::now() + *m, vec![ALL.to_string()], start.clone())));
            self.announce(vec![ALL.to_string()]).await?;
        }
        if again.is_empty() {
            self.place = place(&start);
        }
        let mut target: Option<Position> = None;
        let mut ask = Instant::now();
        let mut last = Instant::now();
        loop {
            let wake = again.front().map_or(ask, |a| a.0.min(ask));
            tokio::select! {
                _ = shared.1.notified() => {}
                _ = tokio::time::sleep_until(wake.into()) => {}
                r = &mut stream.0 => match r {
                    Ok(e) => return Err(e),
                    Err(e) => bail!("reader stopped: {e}"),
                },
                _ = servers.changed() => {
                    let p = servers.borrow_and_update().primary.clone();
                    ensure!(p.is_none_or(|p| Arc::ptr_eq(&p, &server)), "another server is the primary now");
                    continue;
                }
            }
            // Many small transactions together.
            tokio::time::sleep_until((last + Duration::from_millis(10)).into()).await;
            last = Instant::now();
            if target.is_none() && ask <= last {
                target = Some(kind.position(&mut side).await?.0);
            }
            let (batch, pos, wanted, definitions) = {
                let mut s = shared.0.lock();
                let wanted: Vec<_> = s.0.wanted.iter().take(LOOK).cloned().collect();
                s.0.wanted.retain(|t| !wanted.contains(t));
                (std::mem::take(&mut s.1), s.0.pos.clone(), wanted, s.0.definitions)
            };
            self.beat.transactions += batch.transactions;
            self.beat.bytes += batch.bytes;
            self.beat.position = pos.to_string();
            self.beat.position.truncate(500);
            if !batch.changed.is_empty() {
                kind.wait_visible(&mut side, &batch).await?;
                let mut names = catalog.expand(&batch.changed);
                if batch.changed.ddl {
                    catalog = Catalog::load(&mut side).await?;
                    self.beat.unknown_views = catalog.blind.len() as u64;
                    names.extend(catalog.expand(&batch.changed));
                }
                if batch.changed.access {
                    // Who was a member before, and who is one now.
                    names.extend(roles.reach(&batch.changed.users));
                    roles = Roles::load(&mut side).await;
                    names.extend(roles.reach(&batch.changed.users));
                }
                let names: Vec<_> = names.into_iter().collect();
                if again.is_empty() && kind.margins.is_empty() {
                    self.place = place(&pos);
                }
                self.announce(names.clone()).await?;
                again.extend(kind.margins.iter().map(|m| (last + *m, names.clone(), pos.clone())));
                // With several margins.
                again.make_contiguous().sort_by_key(|a| a.0);
            }
            if !wanted.is_empty() {
                let found = primaries(&mut side, wanted).await;
                let mut s = shared.0.lock();
                // What was found may be older than a change of definitions that has been read.
                if s.0.definitions == definitions {
                    s.0.keys.extend(found);
                }
            }
            while again.front().is_some_and(|a| a.0 <= last) {
                let Some(a) = again.pop_front() else { break };
                // The position counts when nothing is left that belongs to it or to an earlier one.
                if again.iter().all(|b| b.2 != a.2 && b.2.reached(&a.2)) {
                    self.place = place(&a.2);
                }
                self.announce(a.1).await?;
            }
            if target.as_ref().is_some_and(|t| pos.reached(t)) {
                (target, ask) = (None, last + Duration::from_secs(1));
                if again.is_empty() {
                    self.place = place(&pos);
                }
                self.beat.n += 1;
                self.beat.problem = None;
                self.announce(vec![]).await?;
            } else if target.is_some() {
                ask = last + Duration::from_millis(200);
            }
        }
    }
}

/// Read events until the connection ends. Returns why.
async fn stream(mut c: BackConn, to: Arc<(Mutex<(Reader, Batch)>, Notify)>) -> anyhow::Error {
    let go = async {
        loop {
            // There is a heartbeat every second.
            let p = tokio::time::timeout(LATE, c.c.packet()).await.map_err(|_| anyhow!("no answer"))??.1;
            match p.first() {
                Some(0) => {
                    let mut s = to.0.lock();
                    let (r, b) = &mut *s;
                    let n = b.transactions;
                    r.read(&p[1..], b).map_err(|e| Reset(format!("not understood: {e:#}")))?;
                    // Also after a heartbeat, which can bring a position.
                    if b.transactions != n || p.get(5) == Some(&27) {
                        drop(s);
                        to.1.notify_one();
                    }
                }
                Some(0xff) => {
                    let (code, text) = parse_error(&p);
                    // 1236: the log does not have what we ask for.
                    return Err(if code == 1236 { Reset(text).into() } else { anyhow!(text) });
                }
                _ => bail!("the server ended the stream"),
            }
        }
    };
    let r: Result<()> = go.await;
    r.err().unwrap_or_else(|| anyhow!("ended"))
}

type Row = HashMap<String, Option<String>>;
fn get(r: &Row, name: &str) -> String {
    r.get(name).cloned().flatten().unwrap_or_default()
}

/// Ask the server, but not forever.
async fn ask(c: &mut BackConn, q: &str) -> Result<Vec<Row>> {
    tokio::time::timeout(Duration::from_secs(20), rows(c, q)).await.map_err(|_| anyhow!("no answer"))?
}

/// The number of RESET statements that the server has run.
async fn resets(c: &mut BackConn) -> Result<u64> {
    let r = ask(c, "show global status like 'Com_reset'").await?;
    Ok(r.first().and_then(|r| get(r, "value").parse().ok()).unwrap_or(0))
}

/// What can be done with this server.
struct Kind {
    id: String,
    maria: bool,
    gtid: bool,
    /// Positions of another server mean something else.
    local: bool,
    /// If there is no way to find out when a change is visible: tell again after these times.
    margins: Vec<Duration>,
    /// Where the log of this server was when we looked last. It never goes back, unless somebody resets it.
    seen: Mutex<Vec<Position>>,
    /// How many RESET statements the server has run. After a reset of the log and as many new changes as before, everything
    /// else looks the same. RESET REPLICA counts too, and FLUSH STATUS may; then we start over for nothing, which is harmless.
    resets: u64,
}

impl Kind {
    async fn find(c: &mut BackConn, s: &Server) -> Result<Self> {
        let q = "show global variables where variable_name in ('version', 'log_bin', 'binlog_format', 'gtid_mode', \
            'server_uuid', 'server_uid', 'server_id', 'hostname', 'port', 'wsrep_on', 'log_slave_updates', \
            'log_replica_updates', 'rpl_semi_sync_master_enabled', 'rpl_semi_sync_source_enabled', \
            'rpl_semi_sync_master_timeout', 'rpl_semi_sync_source_timeout')";
        let v: HashMap<String, String> =
            ask(c, q).await?.iter().map(|r| (get(r, "variable_name").to_lowercase(), get(r, "value"))).collect();
        let v = |n: &str| v.get(n).cloned().unwrap_or_default();
        let on = |n: &str| matches!(v(n).to_uppercase().as_str(), "ON" | "1");
        let at = &s.address;
        ensure!(on("log_bin"), "{at} writes no binary log: set log_bin");
        let format = v("binlog_format");
        ensure!(
            format.is_empty() || format == "ROW",
            "{at} has binlog_format = {format}: set it to ROW, also for sessions that are open already"
        );
        let galera = on("wsrep_on");
        ensure!(
            !galera || on("log_slave_updates") || on("log_replica_updates"),
            "{at} does not log what other nodes of the cluster write: set log_slave_updates"
        );
        let maria = v("version").contains("MariaDB");
        let mut id = v(if maria { "server_uid" } else { "server_uuid" });
        if id.is_empty() {
            id = format!("{}:{}:{}", v("hostname"), v("port"), v("server_id"));
        }
        let mut k = Kind {
            id,
            maria,
            gtid: maria || v("gtid_mode") == "ON",
            local: maria && galera,
            margins: vec![],
            // Before the first look at the position.
            resets: resets(c).await?,
            seen: Default::default(),
        };
        let s = k.status(c).await?;
        let system = ["", "mysql", "sys", "information_schema", "performance_schema"];
        let some = get(&s, "binlog_ignore_db").split(',').any(|d| !system.contains(&d.trim()));
        ensure!(
            get(&s, "binlog_do_db").is_empty() && !some,
            "{at} leaves out databases in its binary log: remove binlog_do_db and binlog_ignore_db"
        );
        if !maria && k.gtid && GtidSet::parse(&get(&s, "executed_gtid_set")).is_none() {
            k.gtid = false;
        }
        if !k.gtid {
            k.local = true;
            k.margins = vec![Duration::from_millis(200)];
            // Others can't see a change until a replica has confirmed it, or this time is over.
            let semi = ["rpl_semi_sync_master", "rpl_semi_sync_source"];
            for x in semi.iter().filter(|x| on(&format!("{x}_enabled"))) {
                let ms = v(&format!("{x}_timeout")).parse().unwrap_or(10_000);
                k.margins.push(Duration::from_millis(200 + u64::min(ms, 60_000)));
            }
        }
        Ok(k)
    }

    async fn status(&self, c: &mut BackConn) -> Result<Row> {
        let r = match self.maria {
            true => ask(c, "show master status").await,
            false => match ask(c, "show binary log status").await {
                // Before MySQL 8.2.
                Err(e) if e.to_string().contains("syntax") => ask(c, "show master status").await,
                r => r,
            },
        };
        r?.into_iter().next().context("no binary log")
    }

    /// The end of the log now: as the position to follow, and in the file.
    async fn position(&self, c: &mut BackConn) -> Result<(Position, Option<Position>)> {
        let (now, file) = self.end(c).await?;
        let new: Vec<_> = [Some(now.clone()), file.clone()].into_iter().flatten().collect();
        // After the position: a reset in between is found the next time.
        let same = resets(c).await? == self.resets;
        let mut seen = self.seen.lock();
        if !same || !new.iter().zip(&*seen).all(|(n, s)| n.reached(s)) {
            return Err(Reset("the binary log has been reset".into()).into());
        }
        *seen = new;
        Ok((now, file.filter(|_| self.maria)))
    }
    async fn end(&self, c: &mut BackConn) -> Result<(Position, Option<Position>)> {
        let s = self.status(c).await?;
        let file = Position::File(get(&s, "file"), get(&s, "position").parse().context("bad position")?);
        if self.maria {
            // In one answer, so that both mean the same transaction. Old versions do not have it there.
            let g = match s.get("gtid_binlog_pos") {
                Some(g) => g.clone().unwrap_or_default(),
                None => get(ask(c, "select @@gtid_binlog_pos as g").await?.first().context("no position")?, "g"),
            };
            return Ok((Position::domains(&g).context("bad position")?, Some(file)));
        }
        if !self.gtid {
            return Ok((file, None));
        }
        let r = ask(c, "select @@global.gtid_executed as g").await?;
        let g = get(r.first().context("no position")?, "g");
        Ok((Position::Gtids(GtidSet::parse(&g).ok_or_else(|| Reset("GTIDs with tags".into()))?), Some(file)))
    }

    /// Ask for the log from a position on.
    async fn ask(&self, c: &mut BackConn, from: &Position) -> Result<()> {
        let mut b = [0u8; 4];
        aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
        // Must be different from those of all servers and other readers.
        let id = u32::from_le_bytes(b) | 1 << 31;
        // We can handle them.
        ask(c, "set @master_binlog_checksum = 'CRC32', @source_binlog_checksum = 'CRC32'").await?;
        ask(c, "set @master_heartbeat_period = 1000000000, @source_heartbeat_period = 1000000000").await?;
        if self.maria {
            let q = format!(
                "set @mariadb_slave_capability = 4, @slave_gtid_strict_mode = 0, @slave_gtid_ignore_duplicates = 0, \
                 @slave_connect_state = '{from}'"
            );
            ask(c, &q).await?;
        }
        Ok(c.c.command(&frame(0, &from.dump(id))).await?)
    }

    /// Changes are written to the log before other sessions can see them. A query that started in between would bring
    /// old data under a new number. Wait until they are visible.
    async fn wait_visible(&self, c: &mut BackConn, b: &Batch) -> Result<()> {
        let (mut pause, start, mut looked) = (0, Instant::now(), Instant::now());
        loop {
            // After a reset of the log, it never becomes visible.
            if looked.elapsed() > Duration::from_secs(1) {
                self.position(c).await?;
                looked = Instant::now();
            }
            ensure!(start.elapsed() < VISIBLE, "a change is in the binary log, but other sessions still don't see it");
            if self.maria {
                let Some(end) = &b.end else { return Ok(()) };
                // What a snapshot taken now contains.
                ask(c, "start transaction with consistent snapshot").await?;
                let r = ask(c, "show status like 'binlog_snapshot%'").await?;
                ask(c, "commit").await?;
                let v = |n: &str| {
                    r.iter().find(|r| get(r, "variable_name").eq_ignore_ascii_case(n)).map(|r| get(r, "value"))
                };
                let (Some(f), Some(p)) = (v("binlog_snapshot_file"), v("binlog_snapshot_position")) else {
                    bail!("the server does not tell the position of a snapshot")
                };
                if Position::File(f, p.parse()?).reached(end) {
                    return Ok(());
                }
            } else if self.gtid && !b.gtids.is_empty() {
                let r = ask(c, &format!("select wait_for_executed_gtid_set('{}', 1) as late", b.gtids)).await?;
                if r.first().is_some_and(|r| get(r, "late") == "0") {
                    return Ok(());
                }
            } else {
                return Ok(());
            }
            pause = (pause * 2 + 1).min(50);
            tokio::time::sleep(Duration::from_millis(pause)).await;
        }
    }
}

/// Who else is concerned when a role loses privileges.
#[derive(Default)]
pub struct Roles {
    /// Role -> its members, users and other roles.
    pub members: HashMap<String, Vec<String>>,
    /// Others can act as these without being listed.
    open: BTreeSet<String>,
}

impl Roles {
    async fn load(c: &mut BackConn) -> Self {
        let mut out = Roles::default();
        let q =
            ["select from_user r, to_user m from mysql.role_edges", "select Role r, User m from mysql.roles_mapping"];
        for q in q {
            for r in ask(c, q).await.unwrap_or_default() {
                out.members.entry(get(&r, "r")).or_default().push(get(&r, "m"));
            }
        }
        // Accounts that others log in as, for example through groups of an operating system.
        for r in ask(c, "select distinct Proxied_user u from mysql.proxies_priv").await.unwrap_or_default() {
            out.open.insert(get(&r, "u"));
        }
        // Roles that everybody has: `a`@`%`,b
        for r in ask(c, "select @@global.mandatory_roles u").await.unwrap_or_default() {
            let name = |s: &str| s.split('@').next().unwrap_or("").trim_matches([' ', '`', '\'', '"']).to_string();
            out.open.extend(get(&r, "u").split(',').map(name));
        }
        out.open.remove("");
        out
    }
    /// The marks for these accounts and all that have their privileges.
    pub fn reach(&self, users: &BTreeSet<String>) -> BTreeSet<String> {
        let mut seen = BTreeSet::new();
        let mut todo: Vec<&String> = users.iter().collect();
        while let Some(u) = todo.pop() {
            if self.open.contains(u) {
                return [ALL.to_string()].into();
            }
            if seen.insert(u) {
                todo.extend(self.members.get(u).into_iter().flatten());
            }
        }
        seen.into_iter().map(|u| format!("{USER}{u}")).collect()
    }
}

/// How changes reach further than the table that is named in the log.
#[derive(Default)]
pub struct Catalog {
    /// Table or view -> views that read it.
    pub views: HashMap<String, Vec<String>>,
    /// Views of unknown content.
    pub blind: Vec<String>,
    /// Table -> tables that it is a part of, with the same primary key: a change of a row is one of the same row there.
    /// They are in `views` as well.
    pub wholes: HashMap<String, Vec<String>>,
    /// Table -> tables whose rows change with its rows through foreign keys. The log does not show them.
    children: HashMap<String, Vec<String>>,
}

impl Catalog {
    async fn load(c: &mut BackConn) -> Result<Self> {
        let mut out = Catalog::default();
        // Views that an account may not read are not even listed.
        ask(c, "select 1 from mysql.db limit 1").await.map_err(|e| {
            anyhow!("the account can't see which tables the views read: GRANT SELECT, SHOW VIEW ON *.* ({e:#})")
        })?;
        let q = "select table_schema as db, table_name as name, view_definition as def from information_schema.views \
            where table_schema not in ('mysql', 'sys', 'information_schema', 'performance_schema')";
        for r in ask(c, q).await.context("reading views")? {
            out.view(&get(&r, "db"), &get(&r, "name"), &get(&r, "def"));
        }
        let q = "select constraint_schema as db, table_name as name, unique_constraint_schema as pdb, \
            referenced_table_name as parent from information_schema.referential_constraints \
            where delete_rule in ('CASCADE', 'SET NULL') or update_rule in ('CASCADE', 'SET NULL')";
        for r in ask(c, q).await.context("reading foreign keys")? {
            let n = |a, b| format!("{}.{}", get(&r, a), get(&r, b)).to_lowercase();
            out.children.entry(n("pdb", "parent")).or_default().push(n("db", "name"));
        }
        Ok(out)
    }
    fn view(&mut self, db: &str, name: &str, def: &str) {
        let me = format!("{db}.{name}").to_lowercase();
        match sql::tables_of(def, db) {
            Some(t) if !def.is_empty() => t.into_iter().for_each(|t| self.views.entry(t).or_default().push(me.clone())),
            _ => self.blind.push(me),
        }
    }
    /// All names under which the changes can be seen: tables, and rows of tables.
    pub fn expand(&self, c: &Changed) -> BTreeSet<String> {
        if c.all {
            return [ALL.to_string()].into();
        }
        #[derive(Default)]
        struct Seen<'a> {
            cascade: bool,
            whole: bool,
            rows: Vec<&'a keys::Keys>,
        }
        // (Name, cascade, rows; None = any)
        let mut todo: Vec<(&str, bool, Option<&keys::Keys>)> =
            c.tables.iter().map(|(t, x)| (t.as_str(), *x, c.rows.get(t))).collect();
        if !todo.is_empty() {
            todo.extend(self.blind.iter().map(|v| (v.as_str(), false, None)));
        }
        let mut seen: HashMap<&str, Seen> = HashMap::new();
        while let Some((t, cascade, rows)) = todo.pop() {
            let s = seen.entry(t).or_default();
            if s.whole && (s.cascade || !cascade) {
                continue;
            }
            s.cascade |= cascade;
            match rows {
                Some(r) => s.rows.push(r),
                None => s.whole = true,
            }
            let wholes = self.wholes.get(t);
            let same = |v: &String| wholes.is_some_and(|w| w.contains(v));
            let views = self.views.get(t).into_iter().flatten();
            todo.extend(views.map(|v| (v.as_str(), false, rows.filter(|_| same(v)))));
            if cascade {
                todo.extend(self.children.get(t).into_iter().flatten().map(|v| (v.as_str(), true, None)));
            }
        }
        // If the list gets too long, the tables with the most changes are announced as a whole.
        let sum = |s: &Seen| s.rows.iter().map(|r| r.set.len()).sum::<usize>();
        let mut sizes: Vec<usize> = seen.values().filter(|s| !s.whole).map(sum).collect();
        sizes.sort_unstable();
        let mut all = 0;
        let most = sizes.iter().take_while(|n| (all += *n, all <= MAX_LIST / 2).1).last().copied().unwrap_or(0);
        let mut out = BTreeSet::new();
        for (t, s) in seen {
            if s.whole || sum(&s) > most {
                out.insert(t.to_string());
                continue;
            }
            for r in s.rows {
                out.extend(r.set.iter().map(|h| format!("{t}{DOC}{h:016x}{}", r.desc)));
            }
        }
        out
    }
}

/// Ask for the primary keys of some tables. None = without one that we can use.
async fn primaries(c: &mut BackConn, tables: Vec<(String, String)>) -> Vec<((String, String), Option<Arc<Primary>>)> {
    let mut out = vec![];
    for t in tables {
        let k = primary(c, &t.0, &t.1).await.unwrap_or_else(|e| {
            tracing::debug!("primary key of {}.{}: {e:#}", t.0, t.1);
            None
        });
        out.push((t, k.map(Arc::new)));
    }
    out
}
async fn primary(c: &mut BackConn, db: &str, table: &str) -> Result<Option<Primary>> {
    let text = |s: &str| s.replace('\\', "\\\\").replace('\'', "''");
    let this = format!("table_schema = '{}' and table_name = '{}'", text(db), text(table));
    let q = format!(
        "select column_name as name, data_type as kind, column_type as full, character_set_name as charset \
         from information_schema.columns where {this} order by ordinal_position"
    );
    let columns = ask(c, &q).await?;
    let q = format!(
        "select column_name as name from information_schema.key_column_usage \
         where {this} and constraint_name = 'PRIMARY' order by ordinal_position"
    );
    let (mut parts, mut names) = (vec![], vec![]);
    for k in ask(c, &q).await? {
        let name = get(&k, "name");
        let Some(at) = columns.iter().position(|c| get(c, "name") == name) else { break };
        let Some(class) = class_of(&get(&columns[at], "kind"), &get(&columns[at], "charset")) else { break };
        parts.push((at, class, get(&columns[at], "full").to_lowercase().contains("unsigned")));
        names.push((class, name));
    }
    let names: Vec<_> = names.iter().map(|(c, n)| (*c, n.as_str())).collect();
    Ok(keys::describe(true, &names).map(|desc| {
        parts.truncate(desc.matches(';').count());
        Primary { width: columns.len(), parts, desc: desc.into() }
    }))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn stored(created: u64, pos: u64) -> Times {
        Times { created, expires: u64::MAX, pos, ..Default::default() }
    }
    fn mins(each: &[u64], unknown: bool) -> Mins {
        Mins { each: each.into(), least: each.iter().copied().min().unwrap_or(0), unknown }
    }
    fn changes() -> Changes {
        let mut cfg = Config::default();
        cfg.invalidation.enabled = true;
        Changes::new(&cfg, Default::default())
    }
    fn news(seq: u64, t: &[&str]) -> News {
        News { seq, marks: vec![(seq, t.iter().map(|t| t.to_string()).collect())], beat: None }
    }

    #[test]
    fn writes_of_our_clients() {
        let mut cfg = Config::default();
        cfg.invalidation.writes = true;
        let c = Changes::new(&cfg, Default::default());
        let t: Vec<String> = vec!["d.a".into(), "d.b".into()];
        let (s, now) = (|age: u64| stored(now_ms() - age, 0), mins(&[0, 0], false));
        assert!(c.working() && c.check(&s(5_000), "u", &t, &now, None).is_ok());
        c.wrote(Some("d.c"));
        assert_eq!(c.check(&s(1_000), "u", &t, &now, None), Ok(()));
        // Nobody knows what it reads.
        assert!(c.check(&s(1_000), "u", &t, &mins(&[0, 0], true), None).is_err());
        c.wrote(Some("d.b"));
        assert!(matches!(c.check(&s(1_000), "u", &t, &now, None), Err(Old::Changed(_, Some(1)))));
        assert!(c.changed(&s(1_000), u64::MAX, &t, &mins(&[0, 60_000], false), None).is_err());
        assert_eq!(c.check(&s(1_000), "u", &t, &mins(&[0, 60_000], false), None), Ok(()));
        assert_eq!(c.check(&stored(now_ms() + 1, 0), "u", &t, &now, None), Ok(()));
        // By a procedure: could be any table.
        c.wrote(None);
        assert!(matches!(
            c.check(&s(1_000), "u", &["d.x".into()], &mins(&[0], false), None),
            Err(Old::Changed(_, None))
        ));
        assert_eq!((c.list(9).len(), c.list(9)[0].changes), (2, 1));
    }

    /// A writer that was held up must not put back the time of a later write.
    #[test]
    fn many_write_to_one_table() {
        let c = Changes { writes: true.into(), ..changes() };
        let (t, m) = (["d.a".to_string()], mins(&[0], false));
        let end = Instant::now() + std::time::Duration::from_millis(500);
        std::thread::scope(|s| {
            for _ in 0..32 {
                s.spawn(|| {
                    while Instant::now() < end {
                        let old = stored(now_ms(), 0);
                        c.stamp(Some("d.a"));
                        assert!(c.check(&old, "u", &t, &m, None).is_err(), "a result from before the write");
                    }
                });
            }
        });
    }

    #[test]
    fn results_and_changes() {
        let c = changes();
        let t: Vec<String> = vec!["d.a".into(), "d.b".into()];
        let now = now_ms();
        c.working.store(true, Relaxed);
        c.apply(news(1, &["d.a"]));
        c.apply(news(2, &["d.c"]));
        assert_eq!(c.check(&stored(now, 1), "u", &t, &mins(&[0, 0], false), None), Ok(()));
        assert!(matches!(
            c.check(&stored(now, 0), "u", &t, &mins(&[0, 0], false), None),
            Err(Old::Changed(_, Some(0)))
        ));
        // Nobody knows what it reads.
        assert!(matches!(c.check(&stored(now, 1), "u", &t, &mins(&[0, 0], true), None), Err(Old::Changed(_, None))));
        assert_eq!(c.check(&stored(now, 2), "u", &t, &mins(&[0, 0], true), None), Ok(()));
        // Young enough, for this table only.
        let s = stored(now - 3_000, 0);
        assert_eq!(c.check(&s, "u", &t, &mins(&[60_000, 0], false), None), Ok(()));
        assert!(c.changed(&s, u64::MAX, &t, &mins(&[60_000, 0], false), None).is_err());
        assert!(c.check(&s, "u", &t, &mins(&[1_000, 0], false), None).is_err());
        c.apply(news(3, &["d.b"]));
        assert!(matches!(c.check(&s, "u", &t, &mins(&[60_000, 0], false), None), Err(Old::Changed(_, Some(1)))));
        c.apply(news(4, &[ALL]));
        assert!(matches!(
            c.check(&stored(now - 9, 3), "u", &t, &mins(&[0, 0], false), None),
            Err(Old::Changed(_, None))
        ));
        assert_eq!(c.check(&stored(now, 4), "u", &t, &mins(&[0, 0], false), None), Ok(()));
        // Changes are not known any more.
        c.working.store(false, Relaxed);
        assert_eq!(c.check(&stored(now, 4), "u", &t, &mins(&[0, 0], false), None), Ok(()));
        let s = stored(now - 20_000, 4);
        assert_eq!(c.check(&s, "u", &t, &mins(&[0, 0], false), None), Err(Old::Unconfirmed));
        assert_eq!(c.check(&s, "u", &t, &mins(&[60_000, 60_000], false), None), Ok(()));
    }

    #[test]
    fn positions_of_data_from_replicas() {
        let c = changes();
        *c.times.lock() = [(1_000, 5), (2_000, 9)].into();
        c.seq.store(9, Relaxed);
        assert_eq!([900, 1_000, 1_001, 2_500].map(|t| c.position(t, 1)), [0, 0, 5, 9]);
        assert_eq!(c.position(900, 0), 9);
        // Many changes within a moment: afterwards the last one is known.
        let c = changes();
        (1..=50).for_each(|n| c.apply(news(n, &["d.a"])));
        assert_eq!((c.position(now_ms() + 1, 1), c.position(now_ms() - 1_000, 1)), (50, 0));
        assert!(c.times.lock().len() < 10);
    }

    #[test]
    fn single_documents() {
        use crate::mongo::{bson::Build, shape::documents};
        let c = changes();
        let q = |i: i32| {
            let b = Build::default().str("find", "a");
            b.doc("filter", &Build::default().int("_id", i).end()).end()
        };
        let (q5, q6) = (q(5), q(6));
        let doc = |i: i32| format!("d.a{DOC}{:016x}", documents(&q(i))[0]);
        let changed = |pos, q: Option<&[u8]>| {
            let q = q.map(|sql| Pin { sql, exec: None, set: &[] });
            c.changed(&stored(now_ms(), pos), 0, &["d.a".into()], &mins(&[0], false), q).is_err()
        };
        c.apply(news(1, &[&doc(5)]));
        assert_eq!([changed(0, Some(&q5)), changed(0, Some(&q6)), changed(0, None)], [true, false, true]);
        assert_eq!([changed(1, Some(&q5)), changed(1, None)], [false, false]);
        c.apply(news(2, &["d.a"]));
        assert_eq!([changed(1, Some(&q6)), changed(2, Some(&q6))], [true, false]);
        // Too many to remember each.
        (0..=MAX_KEYS as i32).for_each(|i| c.apply(news(3, &[&doc(100 + i)])));
        assert_eq!([changed(2, Some(&q6)), changed(3, Some(&q6))], [true, false]);
        c.apply(news(4, &[&doc(6)]));
        assert_eq!([changed(3, Some(&q5)), changed(3, Some(&q6))], [false, true]);
    }

    #[test]
    fn lost_privileges() {
        let c = changes();
        let me =
            |c: &Changes, u: &str, pos| c.check(&stored(now_ms(), pos), u, &["d.a".into()], &mins(&[0], false), None);
        c.apply(news(5, &["d.b"]));
        assert_eq!(me(&c, "a", 4), Ok(()));
        let mark = |u: &str| format!("{USER}{u}");
        c.apply(news(6, &[&mark("a")]));
        assert_eq!((me(&c, "a", 5), me(&c, "A", 5), me(&c, "a", 6)), (Err(Old::Revoked), Ok(()), Ok(())));
        assert!(c.tables.iter().all(|t| !t.key().contains("user:")));
        // Sessions from before may still have them; those from before the first loss are another period.
        let (first, second) = (Joined { pos: 5, period: 0 }, c.joining("a"));
        assert_eq!((c.outdated("a", &first), c.outdated("A", &first), c.outdated("a", &second)), (true, false, false));
        c.apply(news(8, &[&mark("a")]));
        assert!(c.outdated("a", &second) && !c.outdated("a", &c.joining("a")) && c.lost() == 2);
        assert_eq!((second.period, c.joining("a").period), (6, 8));
        // Members of roles, also of roles in roles, and in a circle.
        let of = |r: &str, m: &[&str]| (r.to_string(), m.iter().map(|m| m.to_string()).collect::<Vec<_>>());
        let mut r = Roles { members: [of("r", &["a", "s"]), of("s", &["b", "r"])].into(), ..Default::default() };
        let reach = |r: &Roles, u: &str| r.reach(&[u.to_string()].into()).into_iter().collect::<Vec<_>>();
        assert_eq!(reach(&r, "r"), ["a", "b", "r", "s"].map(mark));
        assert_eq!(reach(&r, "a"), ["a"].map(mark));
        r.open.insert("s".into());
        assert_eq!((reach(&r, "r"), reach(&r, "a")), (vec![ALL.to_string()], vec![mark("a")]));
    }

    #[test]
    fn old_news_is_no_confirmation() {
        let c = changes();
        let beat = |n| News {
            seq: 0,
            marks: vec![],
            beat: serde_json::to_vec(&Beat { n, node: "x".into(), ..Default::default() }).ok(),
        };
        for (n, want) in [(7, false), (7, false), (8, true)] {
            c.apply(beat(n));
            c.tick("");
            assert_eq!(c.working(), want);
        }
    }

    #[test]
    fn views_and_foreign_keys() {
        let mut k = Catalog::default();
        k.view("A", "V", "select `a`.`t`.`x` AS `x` from `a`.`t` join `b`.`u`");
        k.view("a", "w", "select `v`.`x` AS `x` from `a`.`v`");
        k.view("a", "secret", "");
        k.children.insert("a.t".into(), vec!["a.child".into()]);
        k.children.insert("a.child".into(), vec!["a.t".into()]);
        let go = |t: &[(&str, bool)]| {
            let c = Changed { tables: t.iter().map(|t| (t.0.into(), t.1)).collect(), ..Default::default() };
            k.expand(&c).into_iter().collect::<Vec<_>>().join(" ")
        };
        assert_eq!(go(&[("a.t", false)]), "a.secret a.t a.v a.w");
        assert_eq!(go(&[("a.child", true)]), "a.child a.secret a.t a.v a.w");
        assert_eq!(go(&[("b.x", true)]), "a.secret b.x");
        assert_eq!(go(&[]), "");
        // Rows of a table, of the table that it is a part of, and of no view.
        k.views.entry("b.x".into()).or_default().extend(["b.all".into(), "b.v".into()]);
        k.wholes.insert("b.x".into(), vec!["b.all".into()]);
        k.blind.clear();
        let go = |t: &[(&str, bool, &[u64])]| {
            let mut c = Changed::default();
            for (t, more, rows) in t {
                let set = rows.iter().copied().collect();
                c.add(t, *more, (!rows.is_empty()).then(|| keys::Keys { desc: "m;i.id".into(), set }));
            }
            k.expand(&c).into_iter().collect::<Vec<_>>().join(" ").replace(DOC, "#").replace("000000000000000", "")
        };
        assert_eq!(go(&[("b.x", true, &[1, 2])]), "b.all#1m;i.id b.all#2m;i.id b.v b.x#1m;i.id b.x#2m;i.id");
        assert_eq!(go(&[("b.x", true, &[1]), ("b.x", true, &[])]), "b.all b.v b.x");
        assert_eq!(go(&[("b.x", true, &[1]), ("b.all", true, &[])]), "b.all b.v b.x#1m;i.id");
        // Foreign keys: any row may have changed.
        assert_eq!(go(&[("a.t", true, &[1])]), "a.child a.t a.v a.w");
        assert_eq!(go(&[("a.t", false, &[1])]), "a.t#1m;i.id a.v a.w");
        // Many: the others stay what they are.
        let many: Vec<u64> = (1..1000).collect();
        assert_eq!(go(&[("b.u", false, &[1]), ("b.y", false, &many)]), "a.v a.w b.u#1m;i.id b.y");
        let all = Changed { all: true, ..Default::default() };
        assert_eq!(k.expand(&all).into_iter().collect::<Vec<_>>(), [ALL]);
    }
}
