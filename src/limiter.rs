//! Limits the time that a tenant uses on the database, over all proxies.
//!
//! A tenant earns database time all the time and saves what it does not use, up to a maximum. Its queries wait when
//! nothing is left. Answers from the cache cost nothing.

use crate::cache::fdb::Fdb;
use crate::config::Quota;
use crate::stats::now_ms;
use arc_swap::ArcSwapOption;
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};

/// All in microseconds of database time.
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
    pub fn of(q: &Quota) -> Option<Self> {
        let earn = q.database_time?.0 as i64 * 1000;
        let burst = q.burst_database_time.map_or(4 * earn, |b| b.0 as i64 * 1000).max(earn);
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
    /// Without FoundationDB, or while it does not answer: the savings with this proxy.
    own: Mutex<Option<Savings>>,
    own_until: AtomicU64,
    drawing: AtomicBool,
    /// As last seen.
    saved: AtomicI64,
}

/// Look again after at most this long.
const PAUSE_MS: i64 = 100;

impl Limiter {
    pub fn new(name: &str, state: Option<Arc<Fdb>>, q: &Quota) -> Arc<Self> {
        let l = Limiter {
            name: name.into(),
            state,
            rate: Default::default(),
            have: AtomicI64::new(0),
            turn: Default::default(),
            own: Default::default(),
            own_until: AtomicU64::new(0),
            drawing: AtomicBool::new(false),
            saved: AtomicI64::new(0),
        };
        l.set(q);
        Arc::new(l)
    }
    pub fn set(&self, q: &Quota) {
        let new = Rate::of(q);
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
    /// Saved database time in microseconds, if there is a limit.
    pub fn saved_us(&self) -> Option<u64> {
        self.on().then(|| self.saved.load(Relaxed).max(0) as u64)
    }
    /// Nothing left: no time to spend on refreshes.
    pub fn exhausted(&self) -> bool {
        self.on() && self.have.load(Relaxed) <= 0 && self.saved.load(Relaxed) <= 0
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
                    self.own_until.store(now + 5_000, Relaxed);
                }
            }
        }
        let mut own = self.own.lock();
        let (s, got) = Savings::draw(*own, now, want, r);
        *own = Some(s);
        self.saved.store(s.saved, Relaxed);
        got
    }

    /// Wait until a query may start that probably takes `guess` microseconds. Returns for how long it waited.
    pub async fn take(self: &Arc<Self>, guess: u64) -> Duration {
        let Some(r) = self.rate() else { return Duration::ZERO };
        // What is drawn at once: the most that can be used in 200 ms.
        let part = (r.burst / 5).max(1);
        let mut waited = Duration::ZERO;
        let first = self.turn.try_lock();
        if first.is_err() || self.have.load(Relaxed) <= 0 {
            let start = Instant::now();
            let _turn = match first {
                Ok(t) => t,
                Err(_) => self.turn.lock().await,
            };
            while self.have.load(Relaxed) <= 0 {
                let missing = 1 - self.have.load(Relaxed);
                let got = self.draw(missing + part, &r).await;
                if self.have.fetch_add(got, Relaxed) + got > 0 || !self.on() {
                    break;
                }
                let per_s = if self.saved.load(Relaxed) > 0 { r.burst } else { r.earn };
                let ms = (missing - got).max(0) * 1000 / per_s.max(1);
                tokio::time::sleep(Duration::from_millis(ms.clamp(5, PAUSE_MS) as u64)).await;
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
        waited
    }

    /// The query took `us`, and `guess` was taken for it.
    pub fn settle(&self, guess: u64, us: u64) {
        if self.on() {
            self.have.fetch_add(guess as i64 - us as i64, Relaxed);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Ms;

    fn quota(ms: u64, burst: u64, seconds: u64) -> Quota {
        Quota {
            database_time: Some(Ms(ms)),
            burst_database_time: Some(Ms(burst)),
            burst_seconds: Some(seconds),
            ..Default::default()
        }
    }

    #[test]
    fn savings() {
        let r = Rate::of(&quota(100, 400, 10)).unwrap();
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
        assert!(Rate::of(&Quota::default()).is_none());
        assert_eq!(Rate::of(&Quota { database_time: Some(Ms(10)), ..Default::default() }).unwrap().burst, 40_000);
    }

    #[tokio::test]
    async fn evenly_at_the_limit() {
        // 100 ms per second, 1 s of savings = 100 ms; queries of 10 ms by 20 clients.
        let l = Limiter::new("t", None, &quota(100, 1000, 1));
        let done = Arc::new(AtomicU64::new(0));
        let t: Vec<_> = (0..20)
            .map(|_| {
                let (l, done) = (l.clone(), done.clone());
                tokio::spawn(async move {
                    loop {
                        l.take(10_000).await;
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
        l.set(&Quota::default());
        assert_eq!((l.take(1_000_000).await, l.saved_us()), (Duration::ZERO, None));
    }
}
