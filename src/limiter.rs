//! Request units: what the cache does for a tenant, and a limit for it over all proxies.
//!
//! A tenant earns units all the time and saves what it does not use, up to a maximum. Its queries wait when nothing is
//! left, those with an answer in the cache too: a popular result can keep a proxy as busy as a slow query a database.

use crate::cache::fdb::Fdb;
use crate::config::Quota;
use crate::stats::now_ms;
use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// What the proxy did. All numbers here are in thousandths of a unit.
///
/// The weights are measured processor time of the proxy, with a small answer from local memory (about 25 us) as 1.
#[derive(Clone, Copy, Debug)]
pub enum Work {
    /// Answered from local memory, or together with another client's query.
    Local,
    /// Answered from the shared cache.
    Shared,
    /// Passed on to the database.
    Pass,
    /// The same, and the result was kept or could have been.
    Fill,
    /// Sent to the shared cache, in addition.
    Store,
}
impl Work {
    pub fn cost(self, bytes: u64) -> u64 {
        let (each, per_100_kb) = match self {
            Work::Local => (1, 1),
            Work::Shared => (7, 5),
            Work::Pass => (2, 2),
            Work::Fill => (3, 4),
            Work::Store => (15, 10),
        };
        each * 1000 + bytes * per_100_kb / 100
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Rate {
    /// Earned per second.
    pub earn: i64,
    /// The most that can be used per second.
    pub burst: i64,
    /// The most that can be saved.
    pub save: i64,
}

impl Rate {
    /// Request units, in thousandths.
    pub fn units(q: &Quota) -> Option<Self> {
        Self::new(q.request_units? as i64 * 1000, q.burst_request_units.map(|b| b as i64 * 1000), q)
    }
    /// Database queries, in thousandths.
    pub fn queries(q: &Quota) -> Option<Self> {
        Self::new(q.database_queries? as i64 * 1000, q.burst_database_queries.map(|b| b as i64 * 1000), q)
    }
    /// Database time, in us.
    pub fn time(q: &Quota) -> Option<Self> {
        Self::new((q.database_time? * 1e6) as i64, q.burst_database_time.map(|b| (b * 1e6) as i64), q)
    }
    fn new(earn: i64, burst: Option<i64>, q: &Quota) -> Option<Self> {
        let earn = earn.max(1);
        let burst = burst.unwrap_or(4 * earn).max(earn);
        Some(Rate { earn, burst, save: earn * q.burst_seconds.unwrap_or(900).max(1) as i64 })
    }
}

/// What a tenant has, for all proxies together.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize)]
pub struct Savings {
    saved: i64,
    /// Fills with the burst rate and holds one second of it.
    ready: i64,
    /// As of then, ms since epoch.
    at: u64,
}

impl Savings {
    /// Take up to `want`. A tenant that is seen for the first time has full savings.
    pub fn draw(old: Option<Savings>, now: u64, want: i64, r: &Rate) -> (Savings, i64) {
        let o = old.unwrap_or(Savings { saved: r.save, ready: r.burst, at: now });
        // The clocks of the proxies can differ a little: time never runs backwards here.
        let ms = now.saturating_sub(o.at).min(1 << 32) as i64;
        let saved = o.saved.saturating_add(r.earn.saturating_mul(ms) / 1000).min(r.save);
        let ready = o.ready.saturating_add(r.burst.saturating_mul(ms) / 1000).min(r.burst);
        let got = want.min(saved).min(ready).max(0);
        (Savings { saved: saved - got, ready: ready - got, at: now.max(o.at) }, got)
    }
}

pub struct Limiter {
    /// Its key in the shared state.
    name: String,
    state: Option<Arc<Fdb>>,
    rate: ArcSwapOption<Rate>,
    /// What this proxy has drawn and not used yet. Less than 0: used more than it had.
    have: AtomicI64,
    /// Those who have to wait stand in line.
    turn: tokio::sync::Mutex<()>,
    waiting: AtomicU64,
    /// Without FoundationDB, or while it does not answer: the savings with this proxy.
    own: Mutex<Option<Savings>>,
    own_until: AtomicU64,
    drawing: AtomicBool,
    /// As last seen.
    saved: AtomicI64,
}

/// When nothing is left, look again after this long. Not more often: all proxies draw from the same key.
const PAUSE_MS: std::ops::RangeInclusive<i64> = 25..=100;

/// One in the line, also if the client goes away meanwhile.
struct InLine<'a>(&'a AtomicU64);
impl<'a> InLine<'a> {
    fn new(n: &'a AtomicU64) -> Self {
        n.fetch_add(1, Relaxed);
        InLine(n)
    }
}
impl Drop for InLine<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Relaxed);
    }
}

impl Limiter {
    pub fn new(name: &str, state: Option<Arc<Fdb>>, rate: Option<Rate>) -> Arc<Self> {
        let l = Limiter {
            name: name.into(),
            state,
            rate: Default::default(),
            have: AtomicI64::new(0),
            turn: Default::default(),
            waiting: AtomicU64::new(0),
            own: Default::default(),
            own_until: AtomicU64::new(0),
            drawing: AtomicBool::new(false),
            saved: AtomicI64::new(0),
        };
        l.set(rate);
        Arc::new(l)
    }
    pub fn set(&self, new: Option<Rate>) {
        if self.rate.load().as_deref() != new.as_ref() {
            self.rate.store(new.map(Arc::new));
            // Debts from another limit, or none, do not matter any more.
            self.have.store(0, Relaxed);
            self.saved.store(new.map_or(0, |r| r.save), Relaxed);
        }
    }
    pub fn on(&self) -> bool {
        self.rate.load().is_some()
    }
    pub fn rate(&self) -> Option<Rate> {
        self.rate.load().as_deref().copied()
    }
    /// If there is a limit.
    pub fn saved_up(&self) -> Option<u64> {
        self.on().then(|| self.saved.load(Relaxed).max(0) as u64)
    }
    /// Nothing left: no refreshes.
    pub fn exhausted(&self) -> bool {
        self.on() && self.have.load(Relaxed).saturating_add(self.saved.load(Relaxed)) <= 0
    }

    async fn draw(&self, want: i64, r: &Rate) -> i64 {
        let now = now_ms();
        if let Some(s) = self.state.as_ref().filter(|_| self.own_until.load(Relaxed) <= now) {
            match s.draw(&self.name, want, r).await {
                Ok((s, got)) => {
                    *self.own.lock() = Some(s);
                    self.saved.store(s.saved, Relaxed);
                    return got;
                }
                Err(e) => {
                    tracing::debug!("limit of {}: {e:#}", self.name);
                    // Once can be a coincidence.
                    let again = now < self.own_until.load(Relaxed) + 10_000;
                    self.own_until.store(now + if again { 5_000 } else { 500 }, Relaxed);
                }
            }
        }
        let mut own = self.own.lock();
        let (s, got) = Savings::draw(*own, now, want, r);
        *own = Some(s);
        self.saved.store(s.saved, Relaxed);
        got
    }

    /// Take for a query if there is anything left, without waiting.
    pub async fn would(self: &Arc<Self>, guess: u64) -> bool {
        let Some(r) = self.rate() else { return true };
        if self.have.load(Relaxed) <= 0 {
            let got = self.draw((r.burst / 5).max(1000), &r).await;
            self.have.fetch_add(got, Relaxed);
        }
        let ok = self.have.load(Relaxed) > 0;
        if ok {
            self.have.fetch_sub(guess as i64, Relaxed);
        }
        ok
    }

    /// Wait until a query may start that probably costs `guess`. Returns for how long it waited; None = not before
    /// `until`, and nothing was taken.
    pub async fn take(self: &Arc<Self>, guess: u64, until: Option<Instant>) -> Option<Duration> {
        let Some(r) = self.rate() else { return Some(Duration::ZERO) };
        // What is drawn at once: the most that can be used in 200 ms.
        let part = (r.burst / 5).max(1000);
        let mut waited = Duration::ZERO;
        if self.have.load(Relaxed) <= 0 || self.waiting.load(Relaxed) > 0 {
            let start = Instant::now();
            let _one = InLine::new(&self.waiting);
            let _turn = match until {
                Some(u) => tokio::time::timeout_at(u.into(), self.turn.lock()).await.ok()?,
                None => self.turn.lock().await,
            };
            while self.have.load(Relaxed) <= 0 {
                let missing = 1 - self.have.load(Relaxed);
                let got = self.draw(missing + part, &r).await;
                if self.have.fetch_add(got, Relaxed) + got > 0 || !self.on() {
                    break;
                }
                let per_s = if self.saved.load(Relaxed) > 0 { r.burst } else { r.earn };
                let ms = (missing - got).max(0) * 1000 / per_s.max(1);
                let pause = Duration::from_millis(ms.clamp(*PAUSE_MS.start(), *PAUSE_MS.end()) as u64);
                if until.is_some_and(|u| Instant::now() + pause > u) {
                    return None;
                }
                tokio::time::sleep(pause).await;
            }
            waited = start.elapsed();
        }
        let left = self.have.fetch_sub(guess as i64, Relaxed) - guess as i64;
        // Draw more before it is needed, so that nobody has to wait while there are savings.
        if left < part / 2 && self.saved.load(Relaxed) > 0 && !self.drawing.swap(true, Relaxed) {
            let me = self.clone();
            tokio::spawn(async move {
                let got = me.draw(part, &r).await;
                me.have.fetch_add(got, Relaxed);
                me.drawing.store(false, Relaxed);
            });
        }
        Some(waited)
    }

    /// The query cost `cost`, and `guess` was taken for it.
    pub fn settle(&self, guess: u64, cost: u64) {
        if guess != cost && self.on() {
            self.have.fetch_add(guess as i64 - cost as i64, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn quota(units: u64, burst: u64, seconds: u64) -> Quota {
        Quota {
            request_units: Some(units),
            burst_request_units: Some(burst),
            burst_seconds: Some(seconds),
            ..Default::default()
        }
    }

    #[test]
    fn costs() {
        assert_eq!((Work::Local.cost(0), Work::Local.cost(100_000), Work::Shared.cost(1000)), (1000, 2000, 7050));
    }

    #[test]
    fn savings() {
        let r = Rate::units(&quota(100, 400, 10)).unwrap();
        assert_eq!(r, Rate { earn: 100_000, burst: 400_000, save: 1_000_000 });
        // A second at the highest rate, then as much as that rate gives.
        let (s, got) = Savings::draw(None, 1000, 10_000_000, &r);
        assert_eq!(got, 400_000);
        let (s, got) = Savings::draw(Some(s), 1500, 10_000_000, &r);
        assert_eq!(got, 200_000);
        // 1,000,000 + 2 s * 100,000 were there in the end.
        let (s, got) = Savings::draw(Some(s), 2000, 10_000_000, &r);
        assert_eq!((got, s.saved), (200_000, 300_000));
        let (s, got) = Savings::draw(Some(s), 3000, 10_000_000, &r);
        assert_eq!((got, s.saved), (400_000, 0));
        // Nothing saved: what it earns.
        let (s, got) = Savings::draw(Some(s), 3100, 10_000_000, &r);
        assert_eq!(got, 10_000);
        // A clock that is behind changes nothing.
        let (s, got) = Savings::draw(Some(s), 2000, 10_000_000, &r);
        assert_eq!((got, s.at), (0, 3100));
        // Savings have a limit.
        let (s, _) = Savings::draw(Some(s), 10_000_000, 0, &r);
        assert_eq!((s.saved, s.ready), (1_000_000, 400_000));
        assert!(Rate::units(&Quota::default()).is_none());
        assert_eq!(Rate::units(&Quota { request_units: Some(10), ..Default::default() }).unwrap().burst, 40_000);
    }

    #[tokio::test]
    async fn evenly_at_the_limit() {
        // 100 units per second, 1 s of savings = 100; queries of 10 units by 20 clients.
        let l = Limiter::new("t", None, Rate::units(&quota(100, 1000, 1)));
        let done = Arc::new(AtomicU64::new(0));
        let t: Vec<_> = (0..20)
            .map(|_| {
                let (l, done) = (l.clone(), done.clone());
                tokio::spawn(async move {
                    loop {
                        l.take(10_000, None).await;
                        l.settle(10_000, 10_000);
                        done.fetch_add(1, Relaxed);
                    }
                })
            })
            .collect();
        tokio::time::sleep(Duration::from_millis(2000)).await;
        t.iter().for_each(|t| t.abort());
        // The savings are worth 10 queries, two seconds 20 more.
        let n = done.load(Relaxed);
        assert!((25..=35).contains(&n), "{n}");
        assert!(l.exhausted());
        l.set(None);
        assert_eq!((l.take(1_000_000, None).await, l.saved_up()), (Some(Duration::ZERO), None));
    }
}
