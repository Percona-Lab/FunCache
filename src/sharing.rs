//! Whether asking the shared cache is worth it, and when to take the lock on a result.
//!
//! A lookup is a round trip or two over the network. A database next to the application may well be faster. Both
//! times are measured, so each pattern of queries gets its own answer, which changes with the load.

use crate::config::{Fdb, Share};
use crate::stats::Digest;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// A moving average. Updates may get lost if several threads make them at once, which does not matter here.
#[derive(Debug)]
pub struct Avg(AtomicU64);

impl Default for Avg {
    fn default() -> Self {
        Avg(AtomicU64::new(f64::NAN.to_bits()))
    }
}
impl Avg {
    pub fn starting_at(x: f64) -> Self {
        Avg(AtomicU64::new(x.to_bits()))
    }
    pub fn get(&self) -> Option<f64> {
        Some(f64::from_bits(self.0.load(Relaxed))).filter(|x| !x.is_nan())
    }
    /// `last`: how many of the latest values count, roughly.
    pub fn add(&self, x: f64, last: f64) {
        let new = self.get().map_or(x, |a| a + (x - a) / last);
        self.0.store(new.to_bits(), Relaxed);
    }
    /// For times. One very slow case must not change the average for long.
    pub fn time(&self, us: u64) {
        let most = self.get().map_or(f64::INFINITY, |a| a * 10.0 + 100.0);
        self.add((us as f64).min(most), 8.0);
    }
}

/// What the shared cache costs, in microseconds.
#[derive(Default)]
pub struct Costs {
    pub look: Avg,
    /// Taking the lock on a result, after a lookup without one.
    pub lock: Avg,
}

/// When to take the lock that keeps other proxies from running the same query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Lock {
    /// Before the query starts.
    First,
    /// The query starts at once, the lock follows.
    Behind,
    /// The query would be done before the lock is there.
    No,
}

/// None: leave the shared cache alone.
pub fn plan(c: &Fdb, costs: &Costs, d: &Digest, key: u128) -> Option<Lock> {
    let run = d.run_us.get();
    let lock = match (run, costs.lock.get()) {
        (Some(r), Some(l)) if c.lock_first > 0.0 && r < l => Lock::No,
        (Some(r), Some(l)) if r < l * c.lock_first => Lock::Behind,
        _ => Lock::First,
    };
    if c.share == Share::Always {
        return Some(lock);
    }
    let (Some(run), Some(look)) = (run, costs.look.get()) else { return Some(lock) };
    let need = look * c.share_gain;
    // The same results are the sample in all proxies: what one stores, the others look for.
    let sampled = || c.share_sample > 0 && key.is_multiple_of(c.share_sample as u128);
    let found = d.found.get().unwrap_or(1.0).max(c.share_min_found);
    (run * found > need || run > need && sampled()).then_some(lock)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn digest(run_us: u64, found: f64) -> Digest {
        let sql = b"select 1";
        let mut d = Digest::new(sql, &crate::sql::scan(sql, false));
        d.run_us.time(run_us);
        d.found = Avg::starting_at(found);
        d
    }

    #[test]
    fn worth_it() {
        let c = Fdb::default();
        let costs = Costs::default();
        // Nothing known yet: ask, and be careful.
        assert_eq!(plan(&c, &costs, &digest(400, 1.0), 1), Some(Lock::First));
        costs.look.time(3_000);
        costs.lock.time(5_000);
        // The database is faster, even for the sample and if everything was found.
        assert_eq!(plan(&c, &costs, &digest(400, 1.0), 0), None);
        assert_eq!(plan(&c, &costs, &digest(5_900, 1.0), 0), None);
        assert_eq!(plan(&c, &costs, &digest(20_000, 1.0), 1), Some(Lock::Behind));
        assert_eq!(plan(&c, &costs, &digest(100_000, 1.0), 1), Some(Lock::First));
        // Rarely found: only the sample, unless the query takes really long.
        assert_eq!(plan(&c, &costs, &digest(100_000, 0.001), 1), None);
        assert_eq!(plan(&c, &costs, &digest(100_000, 0.001), 64), Some(Lock::First));
        assert_eq!(plan(&c, &costs, &digest(1_000_000, 0.001), 1), Some(Lock::First));
        let always = Fdb { share: Share::Always, ..Fdb::default() };
        assert_eq!(plan(&always, &costs, &digest(400, 0.001), 1), Some(Lock::No));
        let first = Fdb { lock_first: 0.0, ..always };
        assert_eq!(plan(&first, &costs, &digest(400, 0.001), 1), Some(Lock::First));
    }

    #[test]
    fn averages() {
        let a = Avg::default();
        assert_eq!(a.get(), None);
        a.time(1_000);
        a.time(500_000);
        assert!(a.get().unwrap() < 2_500.0, "{a:?}");
        (0..40).for_each(|_| a.time(1_000));
        assert!(a.get().unwrap() < 1_050.0);
    }
}
