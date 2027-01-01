//! What tenants used, by hour. Kept in FoundationDB, where all proxies add to it, or in memory for two days.

use crate::cache::fdb::Fdb;
use anyhow::Result;
use parking_lot::Mutex;
use serde::Serialize;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// Only ever added to.
pub const FIELDS: usize = 9;
pub type Sums = [u64; FIELDS];

/// One tenant in one hour, or several of them together.
#[derive(Clone, Copy, Debug, Default, PartialEq, Serialize)]
pub struct Used {
    /// queries, from_cache, database_us, refresh_us, saved_us, sent_bytes, waited_us, refused, thousandths of request units
    pub sums: Sums,
    /// The most at one time.
    pub shared_bytes: u64,
    pub connections: u64,
}
impl Used {
    pub fn add(&mut self, o: &Used) {
        self.sums.iter_mut().zip(o.sums).for_each(|(a, b)| *a += b);
        self.shared_bytes = self.shared_bytes.max(o.shared_bytes);
        self.connections = self.connections.max(o.connections);
    }
}

/// The most connections at one time since it was last written down, so that a short rush is not missed.
#[derive(Default)]
pub struct Peak(AtomicU64);
impl Peak {
    pub fn see(&self, n: u64) {
        self.0.fetch_max(n, Relaxed);
    }
    pub fn get(&self, now: u64) -> u64 {
        self.0.load(Relaxed).max(now)
    }
    /// `n` is written down. A higher one that came since then stays.
    pub fn written(&self, n: u64) {
        let seen = self.0.load(Relaxed);
        if seen <= n {
            let _ = self.0.compare_exchange(seen, 0, Relaxed, Relaxed);
        }
    }
}

/// (hours since 1970, tenant). An empty name stands for the whole server group.
pub type Hours = BTreeMap<(u32, String), Used>;

const HOUR_MS: u64 = 3_600_000;
const KEEP_IN_MEMORY: u32 = 48;
/// About 13 months.
const KEEP: u32 = 400 * 24;

pub fn hour(ms: u64) -> u32 {
    (ms / HOUR_MS) as u32
}
/// "2026-12-30 10:00", in UTC.
pub fn hour_text(h: u32) -> String {
    let (y, m, d) = date((h / 24) as i64);
    format!("{y:04}-{m:02}-{d:02} {:02}:00", h % 24)
}
/// "2026-12-30T10:00:00Z"
pub fn rfc3339(ms: u64) -> String {
    let s = ms / 1000;
    let (y, m, d) = date((s / 86_400) as i64);
    format!("{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z", s / 3600 % 24, s / 60 % 60, s % 60)
}
/// "2026-12-30T10:00:00.250Z"
pub fn rfc3339_ms(ms: u64) -> String {
    format!("{}.{:03}Z", rfc3339(ms).trim_end_matches('Z'), ms % 1000)
}
/// Days since 1970 of a date: the opposite of `date`.
pub fn days(y: i64, m: i64, d: i64) -> i64 {
    let y = if m <= 2 { y - 1 } else { y };
    let (era, yoe) = (y.div_euclid(400), y.rem_euclid(400));
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    era * 146_097 + yoe * 365 + yoe / 4 - yoe / 100 + doy - 719_468
}
/// Year, month and day.
fn date(days: i64) -> (i64, i64, i64) {
    // Howard Hinnant's civil_from_days, for days after 1970.
    let z = days + 719_468;
    let (era, doe) = (z / 146_097, z % 146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let (d, m) = (doy - (153 * mp + 2) / 5 + 1, if mp < 10 { mp + 3 } else { mp - 9 });
    (yoe + era * 400 + (m <= 2) as i64, m, d)
}

#[derive(Default)]
pub struct Ledger {
    /// Counters as of the last time, and what was written for the hour.
    last: Mutex<HashMap<String, (u32, Used)>>,
    memory: Mutex<Hours>,
    cleaned: Mutex<u32>,
    /// Held from reading the counters until they are written: otherwise two at once would write the same twice.
    pub one: tokio::sync::Mutex<()>,
}

impl Ledger {
    /// Take the counters of all tenants down. After an error the next call makes up for it.
    pub async fn write(&self, state: Option<&Arc<Fdb>>, now: u32, all: Vec<(String, Used)>) -> Result<()> {
        let mut new: Hours = Default::default();
        {
            let last = self.last.lock();
            for (name, u) in &all {
                let (h, old) = last.get(name).copied().unwrap_or_default();
                let sums: Sums = std::array::from_fn(|i| u.sums[i].wrapping_sub(old.sums[i]));
                let grown = h != now || u.shared_bytes > old.shared_bytes || u.connections > old.connections;
                if sums != Sums::default() || grown && u.shared_bytes + u.connections > 0 {
                    new.insert((now, name.clone()), Used { sums, ..*u });
                }
            }
        }
        if new.is_empty() {
            return Ok(());
        }
        if let Some(s) = state {
            for part in new.iter().collect::<Vec<_>>().chunks(500) {
                s.add_usage(part).await?;
                self.written(now, part.iter().map(|(k, _)| k.1.as_str()), &all);
            }
            if std::mem::replace(&mut *self.cleaned.lock(), now) != now {
                s.forget_usage(now.saturating_sub(KEEP)).await?;
            }
        } else {
            let mut m = self.memory.lock();
            new.iter().for_each(|(k, u)| m.entry(k.clone()).or_default().add(u));
            *m = m.split_off(&(now.saturating_sub(KEEP_IN_MEMORY), String::new()));
            drop(m);
            self.written(now, new.keys().map(|k| k.1.as_str()), &all);
        }
        Ok(())
    }
    fn written<'a>(&self, now: u32, names: impl Iterator<Item = &'a str>, all: &[(String, Used)]) {
        let all: HashMap<&str, &Used> = all.iter().map(|(n, u)| (n.as_str(), u)).collect();
        let mut last = self.last.lock();
        for n in names {
            let mut u = *all[n];
            if let Some((_, o)) = last.get(n).filter(|(h, _)| *h == now) {
                u.shared_bytes = u.shared_bytes.max(o.shared_bytes);
                u.connections = u.connections.max(o.connections);
            }
            last.insert(n.into(), (now, u));
        }
    }

    pub async fn read(&self, state: Option<&Arc<Fdb>>, from: u32) -> Result<Hours> {
        match state {
            Some(s) => s.usage(from).await,
            None => Ok(self.memory.lock().range((from, String::new())..).map(|(k, u)| (k.clone(), *u)).collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn hours() {
        assert_eq!(hour_text(hour(0)), "1970-01-01 00:00");
        assert_eq!(hour_text(hour(1_709_210_096_000)), "2024-02-29 12:00");
        assert_eq!(hour_text(hour(1_798_761_599_000)), "2026-12-31 23:00");
        assert_eq!(hour_text(hour(4_107_542_400_000)), "2100-03-01 00:00");
    }

    #[test]
    fn peak() {
        let p = Peak::default();
        [3, 9, 4].iter().for_each(|n| p.see(*n));
        assert_eq!((p.get(2), p.get(12)), (9, 12));
        p.see(10);
        p.written(9);
        assert_eq!(p.get(2), 10, "came while the other one was written");
        p.written(10);
        assert_eq!(p.get(2), 2);
    }

    #[tokio::test]
    async fn ledger() {
        let l = Ledger::default();
        let used = |q, shared| Used { sums: [q, 0, 0, 0, 0, 0, 0, 0, 0], shared_bytes: shared, connections: 0 };
        let w = async |h, q, s| l.write(None, h, vec![("a".into(), used(q, s)), ("idle".into(), used(0, 0))]).await;
        w(100, 5, 10).await.unwrap();
        w(100, 7, 30).await.unwrap();
        w(100, 7, 20).await.unwrap();
        w(101, 10, 20).await.unwrap();
        let r = l.read(None, 100).await.unwrap();
        let v: Vec<_> = r.iter().map(|((h, n), u)| (*h, n.as_str(), u.sums[0], u.shared_bytes)).collect();
        assert_eq!(v, [(100, "a", 7, 30), (101, "a", 3, 20)]);
        w(160, 11, 0).await.unwrap();
        assert_eq!(l.read(None, 0).await.unwrap().len(), 1, "old hours are forgotten");
    }
}
