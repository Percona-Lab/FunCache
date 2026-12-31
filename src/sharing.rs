//! Whether asking the shared cache is worth it.
//!
//! A lookup is a round trip over the network. A database next to the application may well be faster. Both
//! times are measured, so each pattern of queries gets its own answer, which changes with the load.

use crate::config::{Share, Shared};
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

/// Is the shared cache asked for this result? `look`: how long that takes, in microseconds.
pub fn worth(c: &Shared, look: Option<f64>, d: &Digest, key: u128) -> bool {
    let (Some(run), Some(look)) = (d.run_us.get(), look) else { return true };
    if c.share == Share::Always {
        return true;
    }
    let need = look * c.share_gain;
    // The same results are the sample in all proxies: what one stores, the others look for.
    let sampled = || c.share_sample > 0 && key.is_multiple_of(c.share_sample as u128);
    let found = d.found.get().unwrap_or(1.0).max(c.share_min_found);
    run * found > need || run > need && sampled()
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
        let c = Shared::default();
        // Nothing known yet: ask.
        assert!(worth(&c, None, &digest(400, 1.0), 1));
        let ask = |run, found, key| worth(&c, Some(3_000.0), &digest(run, found), key);
        // The database is faster, even for the sample and if everything was found.
        assert!(!ask(400, 1.0, 0) && !ask(5_900, 1.0, 0));
        assert!(ask(20_000, 1.0, 1));
        // Rarely found: only the sample, unless the query takes really long.
        assert!(!ask(100_000, 0.001, 1) && ask(100_000, 0.001, 64) && ask(1_000_000, 0.001, 1));
        let always = Shared { share: Share::Always, ..Shared::default() };
        assert!(worth(&always, Some(3_000.0), &digest(400, 0.001), 1));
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
