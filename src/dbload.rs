//! Limits for what a tenant does on the database: queries at the same time, queries and database time per second, and
//! how long one query may run. Answers from the cache do not count.

use crate::cache::fdb::Fdb;
use crate::config::Quota;
use crate::limiter::{Limiter, Rate};
use crate::policy::duration;
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use std::collections::{HashMap, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::oneshot;

/// How long a query waits for a limit before it fails, unless `database_wait` says otherwise.
const WAIT_MS: u64 = 10_000;

/// In what the proxies tell each other, before the name of a user: running queries, not connections.
pub const DEMAND: char = '\u{1}';
/// The same before the id of a query pattern.
pub const PATTERN: char = '\u{2}';

/// Queries that may run at the same time. Others stand in line; the first in the line is the next.
#[derive(Default)]
pub struct Slots {
    /// Over all proxies. 0 = no limit.
    max: AtomicU64,
    line: Mutex<Line>,
}
#[derive(Default)]
struct Line {
    running: u64,
    waiting: VecDeque<oneshot::Sender<Slot>>,
    /// The most that were running and waiting since the others were told.
    peak: u64,
    /// What they were told.
    told: u64,
    /// How many want to run with other proxies, as of a moment ago, and if the name of the proxy is before ours.
    others: Vec<(u64, bool)>,
}
/// A running query.
pub struct Slot(Arc<Slots>);
impl Drop for Slot {
    fn drop(&mut self) {
        self.0.line.lock().running -= 1;
        self.0.wake();
    }
}

impl Slots {
    pub fn on(&self) -> bool {
        self.max.load(Relaxed) > 0
    }
    /// How many may run here. The proxies divide the limit by how many want to; each has at least one. All of them
    /// calculate the same.
    fn room(&self, l: &Line, now: u64) -> u64 {
        let max = self.max.load(Relaxed);
        if max == 0 || l.others.is_empty() {
            return if max == 0 { u64::MAX } else { max };
        }
        // Between two queries of a client there is one less for a moment, which means nothing.
        let mine = now.max(l.told).max(1);
        let all = mine + l.others.iter().map(|o| o.0).sum::<u64>();
        let (part, rest) = (max * mine / all, max * mine % all);
        // What rounding down leaves over goes to those who lost most by it.
        let left = max - part - l.others.iter().map(|o| max * o.0 / all).sum::<u64>();
        let before = l.others.iter().map(|o| (max * o.0 % all, o.1)).filter(|o| o.0 > rest || o.0 == rest && o.1);
        (part + ((before.count() as u64) < left) as u64).max(1)
    }
    /// A slot, or the place in the line. `force`: also if there is none free.
    fn enter(self: &Arc<Self>, force: bool) -> Result<Slot, oneshot::Receiver<Slot>> {
        let mut l = self.line.lock();
        let all = l.running + l.waiting.len() as u64 + 1;
        l.peak = l.peak.max(all);
        if force || l.waiting.is_empty() && l.running < self.room(&l, all) {
            l.running += 1;
            return Ok(Slot(self.clone()));
        }
        let (tx, rx) = oneshot::channel();
        l.waiting.push_back(tx);
        Err(rx)
    }
    /// A slot, if one is free and nobody waits for it.
    fn enter_if_free(self: &Arc<Self>) -> Option<Slot> {
        let mut l = self.line.lock();
        let all = l.running + 1;
        if !l.waiting.is_empty() || l.running >= self.room(&l, all) {
            return None;
        }
        l.peak = l.peak.max(all);
        l.running = all;
        Some(Slot(self.clone()))
    }
    /// Wait for a slot; the time that it took. None = not before `until`.
    async fn turn(self: &Arc<Self>, until: Option<Instant>) -> Option<(Slot, Duration)> {
        let rx = match self.enter(false) {
            Ok(s) => return Some((s, Duration::ZERO)),
            Err(rx) => rx,
        };
        let start = Instant::now();
        let got = match until {
            Some(u) => tokio::time::timeout_at(u.into(), rx).await.ok(),
            None => Some(rx.await),
        };
        let Some(Ok(s)) = got else {
            self.line.lock().waiting.retain(|w| !w.is_closed());
            return None;
        };
        Some((s, start.elapsed()))
    }
    /// For one pattern of queries. Inside of a transaction it has to wait too, as some applications do everything in one.
    /// Others may need what this one has locked, so there always is an end.
    pub async fn turn_of_pattern(
        self: &Arc<Self>,
        since: Instant,
        wait: Option<u64>,
        open: bool,
    ) -> Result<(Slot, Duration), Late> {
        let ms = wait.unwrap_or(WAIT_MS);
        let ms = if ms == 0 && open { WAIT_MS } else { ms };
        let until = (ms > 0).then(|| since + Duration::from_millis(ms));
        self.turn(until).await.ok_or_else(|| {
            let t = duration(since.elapsed().as_millis() as u64);
            Late(format!("no turn after {t}, limit of {} at the same time", self.max.load(Relaxed)))
        })
    }
    /// For a refresh: only if there is room.
    pub fn turn_if_free(self: &Arc<Self>) -> Option<Slot> {
        self.enter_if_free()
    }
    /// Let in as many as there is room for.
    fn wake(self: &Arc<Self>) {
        loop {
            let mut l = self.line.lock();
            if l.waiting.is_empty() || l.running >= self.room(&l, l.running + l.waiting.len() as u64) {
                return;
            }
            let next = l.waiting.pop_front().filter(|n| !n.is_closed());
            l.running += next.is_some() as u64;
            drop(l);
            // If it has just left, the slot comes back.
            next.map(|n| n.send(Slot(self.clone())));
        }
    }
    pub fn set(self: &Arc<Self>, max: u64) {
        self.max.store(max, Relaxed);
        self.wake();
    }
    /// Running, waiting.
    pub fn now(&self) -> (u64, u64) {
        let l = self.line.lock();
        (l.running, l.waiting.iter().filter(|w| !w.is_closed()).count() as u64)
    }
    /// The most that wanted to run since the last call.
    pub fn demand(&self) -> u64 {
        let mut l = self.line.lock();
        let now = l.running + l.waiting.len() as u64;
        l.told = std::mem::replace(&mut l.peak, now);
        l.told
    }
    /// What the other proxies said. `key`: `DEMAND` and the user, or nothing for the whole group; `PATTERN` and the id.
    pub fn set_elsewhere(self: &Arc<Self>, me: &str, all: &[(String, HashMap<String, u64>)], key: &str) {
        if self.on() {
            let one =
                |(p, n): &(String, HashMap<String, u64>)| Some((*n.get(key).filter(|n| **n > 0)?, p.as_str() < me));
            self.line.lock().others = all.iter().filter_map(one).collect();
            self.wake();
        }
    }
}

/// All of them for one tenant.
pub struct DbLimits {
    pub quota: ArcSwap<Quota>,
    queries: Arc<Limiter>,
    time: Arc<Limiter>,
    pub slots: Arc<Slots>,
}

/// The query has waited for too long: for this.
#[derive(Debug, PartialEq)]
pub struct Late(pub String);

/// How the wait was.
#[derive(Default)]
pub struct Waited {
    pub time: Duration,
    /// Not enforced, but it would have had to wait.
    pub would: bool,
}

impl DbLimits {
    /// `key` is unique among the tenants.
    pub fn new(key: &str, state: Option<Arc<Fdb>>, q: &Quota) -> Arc<Self> {
        let l = DbLimits {
            quota: Default::default(),
            queries: Limiter::new(&format!("q/{key}"), state.clone(), None),
            time: Limiter::new(&format!("t/{key}"), state, None),
            slots: Default::default(),
        };
        l.set(q);
        Arc::new(l)
    }
    pub fn set(&self, q: &Quota) {
        self.quota.store(Arc::new(q.clone()));
        self.queries.set(Rate::queries(q));
        self.time.set(Rate::time(q));
        self.slots.set(q.database_running.unwrap_or(0));
    }
    /// Does anything have to be asked before a query?
    pub fn on(&self) -> bool {
        self.slots.on() || self.queries.on() || self.time.on()
    }
    fn trial(&self) -> bool {
        self.quota.load().database_trial == Some(true)
    }
    pub fn wait_ms(&self) -> u64 {
        self.quota.load().database_wait.map_or(WAIT_MS, |w| w.0)
    }
    /// The longest run time that the server has to enforce, in ms.
    pub fn timeout(&self) -> Option<u64> {
        let q = self.quota.load();
        q.database_timeout.map(|t| t.0).filter(|_| q.database_trial != Some(true))
    }
    /// Did a query run longer than is allowed?
    pub fn overran(&self, us: u64) -> bool {
        self.quota.load().database_timeout.is_some_and(|t| us > (t.0 + t.0 / 10 + 10) * 1000)
    }
    /// Nothing left: no refreshes.
    pub fn exhausted(&self) -> bool {
        !self.trial() && (self.queries.exhausted() || self.time.exhausted())
    }

    /// Before a query that probably takes `guess_us`. It has arrived at `since`.
    ///
    /// `free` = it must not wait, for example because it holds locks. It still counts, so that others wait.
    pub async fn enter(self: &Arc<Self>, since: Instant, guess_us: u64, free: bool) -> Result<(Held, Waited), Late> {
        let guess = guess_us.max(1000);
        let mut h = Held { of: self.clone(), queries: Some(0), time: Some(0), slot: None, start: None };
        let mut w = Waited::default();
        if free {
            h.slot = self.slots.on().then(|| self.slots.enter(true).ok()).flatten();
        } else if self.trial() {
            h.queries = self.queries.would(1000).await.then_some(1000);
            h.time = self.time.would(guess).await.then_some(guess);
            // Of those that would wait, none holds a slot.
            h.slot = self.slots.on().then(|| self.slots.enter_if_free()).flatten();
            w.would = h.queries.is_none() || h.time.is_none() || self.slots.on() && h.slot.is_none();
        } else {
            let q = self.quota.load_full();
            let until = Some(self.wait_ms()).filter(|ms| *ms > 0);
            let until = until.map(|ms| since + Duration::from_millis(ms));
            let late = |what: String| {
                let t = duration(since.elapsed().as_millis() as u64);
                Late(format!("no turn after {t}, limit of {what}"))
            };
            // Without savings to draw on, asking takes a moment too. That is not waiting.
            let real = |d: Duration| if d >= Duration::from_millis(10) { d } else { Duration::ZERO };
            match self.queries.take(1000, until).await {
                Some(t) => w.time += real(t),
                None => {
                    return Err(late(format!("{} database queries per second", q.database_queries.unwrap_or(0))));
                }
            }
            h.queries = Some(1000);
            match self.time.take(guess, until).await {
                Some(t) => w.time += real(t),
                None => {
                    let n = q.database_time.unwrap_or(0.0);
                    return Err(late(format!("{n} s of database time per second")));
                }
            }
            h.time = Some(guess);
            if self.slots.on() {
                let Some((s, t)) = self.slots.turn(until).await else {
                    let n = q.database_running.unwrap_or(0);
                    return Err(late(format!("{n} database queries at the same time")));
                };
                w.time += t;
                h.slot = Some(s);
            }
        }
        h.start = Some(Instant::now());
        Ok((h, w))
    }

    /// For a refresh: only if there is room right now.
    pub async fn enter_if_free(self: &Arc<Self>) -> Option<Held> {
        let slot = match self.slots.on() {
            true if self.trial() => self.slots.enter(true).ok(),
            // Several refreshes at once must not take the same one.
            true => Some(self.slots.enter_if_free()?),
            false => None,
        };
        Some(Held { of: self.clone(), queries: Some(0), time: Some(0), slot, start: Some(Instant::now()) })
    }
}

/// What a running query holds and has been charged for in advance. None = it does not count.
pub struct Held {
    of: Arc<DbLimits>,
    queries: Option<u64>,
    time: Option<u64>,
    slot: Option<Slot>,
    start: Option<Instant>,
}
impl Held {
    pub fn done(mut self, us: u64) {
        self.settle(1000, us);
    }
    fn settle(&mut self, queries: u64, us: u64) {
        self.queries.take().into_iter().for_each(|g| self.of.queries.settle(g, queries));
        self.time.take().into_iter().for_each(|g| self.of.time.settle(g, us));
        self.slot = None;
    }
}
impl Drop for Held {
    fn drop(&mut self) {
        // The connection was lost, or the query never started.
        match self.start {
            Some(s) => self.settle(1000, s.elapsed().as_micros() as u64),
            None => self.settle(0, 0),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Ms;

    fn limits(q: &str) -> Arc<DbLimits> {
        DbLimits::new("x", None, &toml::from_str(q).unwrap())
    }
    async fn enter(l: &Arc<DbLimits>) -> Result<(Held, Waited), Late> {
        l.enter(Instant::now(), 0, false).await
    }

    #[tokio::test]
    async fn one_after_the_other() {
        let l = limits("database_running = 2\ndatabase_wait = '100ms'");
        let a = enter(&l).await.unwrap().0;
        let b = enter(&l).await.unwrap().0;
        assert!(enter(&l).await.err().unwrap().0.ends_with("limit of 2 database queries at the same time"));
        // One that holds locks runs at once, and counts.
        let c = l.enter(Instant::now(), 0, true).await.unwrap().0;
        assert_eq!((l.slots.now(), l.slots.demand()), ((3, 0), 3));
        a.done(5);
        assert!(enter(&l).await.is_err());
        // In the order of arrival, also if some give up.
        let order = Arc::new(Mutex::new(vec![]));
        l.set(&Quota { database_wait: Some(Ms(0)), ..(**l.quota.load()).clone() });
        let t: Vec<_> = (0..6)
            .map(|i| {
                let (l, order) = (l.clone(), order.clone());
                tokio::spawn(async move {
                    tokio::time::sleep(Duration::from_millis(i * 10)).await;
                    let h = enter(&l).await.unwrap();
                    order.lock().push(i);
                    tokio::time::sleep(Duration::from_millis(5)).await;
                    assert!(l.slots.now().0 <= 2, "{:?}", l.slots.now());
                    drop(h);
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(80)).await;
        assert_eq!(l.slots.now(), (2, 6));
        t[2].abort();
        tokio::time::sleep(Duration::from_millis(5)).await;
        assert_eq!(l.slots.now(), (2, 5));
        drop((b, c));
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!((order.lock().clone(), l.slots.now()), (vec![0, 1, 3, 4, 5], (0, 0)));
    }

    #[tokio::test]
    async fn shared_by_proxies_and_lifted() {
        let l = limits("database_running = 10");
        // However the demand is, the parts are the whole.
        let part = |max: u64, n: &[u64], i: usize| {
            l.slots.max.store(max, Relaxed);
            let others = (0..n.len()).filter(|j| *j != i).map(|j| (n[j], j < i)).collect();
            l.slots.room(&Line { told: n[i], others, ..Default::default() }, 0)
        };
        for (max, n) in
            [(4, vec![10, 10]), (3, vec![10, 10]), (10, vec![7, 7, 7]), (100, vec![1, 50, 3, 9]), (5, vec![9])]
        {
            let parts: Vec<_> = (0..n.len()).map(|i| part(max, &n, i)).collect();
            assert_eq!(parts.iter().sum::<u64>(), max, "{n:?} {parts:?}");
        }
        assert_eq!([0, 1].map(|i| part(1, &[5, 5], i)), [1, 1]);
        l.slots.max.store(10, Relaxed);
        l.slots.set_elsewhere("me", &[("a".into(), [(DEMAND.to_string() + "u", 90)].into())], "\u{1}u");
        let _a = enter(&l).await.unwrap();
        let l2 = l.clone();
        let b = tokio::spawn(async move { enter(&l2).await.is_ok() });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert_eq!(l.slots.now(), (1, 1));
        l.set(&Quota::default());
        assert!(b.await.unwrap());
        assert!(!l.on());
    }

    #[tokio::test]
    async fn time_and_number() {
        // 100 ms per second, and as much saved. The first query takes three times that.
        let l = limits("database_time = 0.1\nburst_seconds = 1\ndatabase_wait = '300ms'");
        enter(&l).await.unwrap().0.done(300_000);
        assert!(l.exhausted());
        let e = enter(&l).await.err().unwrap().0;
        assert!(e.contains("limit of 0.1 s of database time per second"), "{e}");
        // The debt is 200 ms, so it is paid after 2 s.
        l.set(&Quota { database_wait: Some(Ms(3_000)), ..(**l.quota.load()).clone() });
        let w = enter(&l).await.unwrap().1.time.as_millis();
        assert!((1_300..2_100).contains(&w), "{w}");

        let l = limits("database_queries = 20\nburst_seconds = 1\ndatabase_wait = '0ms'");
        let start = Instant::now();
        for _ in 0..40 {
            enter(&l).await.unwrap().0.done(1);
        }
        let t = start.elapsed().as_millis();
        assert!((850..1_300).contains(&t), "{t}");
    }

    #[tokio::test]
    async fn trial() {
        let l = limits("database_trial = true\ndatabase_running = 1\ndatabase_timeout = '1s'");
        let a = enter(&l).await.unwrap();
        let b = enter(&l).await.unwrap();
        assert_eq!((a.1.would, b.1.would, l.timeout(), l.overran(2_000_000)), (false, true, None, true));
        drop((a, b));
        // With half of what is needed, half of the queries would wait.
        let l =
            limits("database_trial = true\ndatabase_queries = 100\nburst_seconds = 1\nburst_database_queries = 100");
        let mut would = 0;
        for _ in 0..400 {
            let x = enter(&l).await.unwrap();
            would += x.1.would as u32;
            x.0.done(1);
            tokio::time::sleep(Duration::from_millis(4)).await;
        }
        assert!((30..250).contains(&would), "{would}");
        assert!(!l.exhausted());
    }
}
