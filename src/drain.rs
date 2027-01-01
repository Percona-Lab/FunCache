//! An orderly end: first the load balancers learn of it, then sessions end when they have finished what they do.

use crate::app::{App, Common, Msg};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::watch;
use tokio::task::JoinHandle;

/// How far the end has come, and how many sessions ended in which way.
pub struct Ending {
    /// The process has been told to stop.
    pub stopping: watch::Sender<bool>,
    pub idle: AtomicU64,
    pub finished: AtomicU64,
    pub cut: AtomicU64,
}
impl Default for Ending {
    fn default() -> Self {
        let n = || AtomicU64::new(0);
        Ending { stopping: watch::Sender::new(false), idle: n(), finished: n(), cut: n() }
    }
}
impl Ending {
    pub fn stopping(&self) -> bool {
        *self.stopping.borrow()
    }
    /// A session has ended because it was asked to. Had it something to finish first?
    pub fn left(&self, finished: bool) {
        if self.stopping() {
            if finished { &self.finished } else { &self.idle }.fetch_add(1, Relaxed);
        }
    }
}

/// Sessions with something that the server forgets with them, such as a temporary table, are asked last.
const LAST: f64 = 0.8;
/// The others are asked during this part of the time, so that not all clients log in again in the same moment.
const SPREAD: f64 = 1.0 / 3.0;
/// A session that hears of it only after this time had something to do.
pub const BUSY: Duration = Duration::from_millis(20);

/// When to ask a session, as part of the time there is.
fn turn(id: u32, keeps: bool) -> f64 {
    if keeps { LAST } else { (id.wrapping_mul(0x9e37_79b9) as f64 / u32::MAX as f64) * SPREAD }
}

/// Everything that `accepting` still accepts, and all sessions, within `shutdown.delay` and `shutdown.drain`.
pub async fn drain(common: &Arc<Common>, groups: &[Arc<App>], accepting: Vec<JoinHandle<()>>) {
    let c = &common.cfg.shutdown;
    tokio::time::sleep(c.delay.get()).await;
    let drain = c.drain.get();
    if drain.is_zero() {
        return;
    }
    // The ports close here.
    accepting.iter().for_each(|a| a.abort());
    let n = common.open.load(Relaxed);
    let open = || common.open.load(Relaxed) > 0;
    tracing::info!("no new connections any more; {n} may finish what they do, for at most {drain:?}");
    ask(groups, drain, open).await;
    common.ending.cut.fetch_add(cut(groups), Relaxed);
    // So that they can say goodbye.
    let end = Instant::now() + Duration::from_secs(1);
    while open() && groups.iter().any(|g| !g.conn_ids.is_empty()) && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    let n = |x: &AtomicU64| x.load(Relaxed);
    let e = &common.ending;
    tracing::info!("connections ended: {} idle, {} after finishing, {} cut", n(&e.idle), n(&e.finished), n(&e.cut));
}

/// The sessions of a group that was removed from the configuration, within `shutdown.drain`.
pub async fn group(g: &Arc<App>) {
    let (all, time) = (std::slice::from_ref(g), g.common.cfg.shutdown.drain.get());
    let open = || !g.conn_ids.is_empty();
    ask(all, time, open).await;
    cut(all);
    let end = Instant::now() + Duration::from_secs(1);
    while open() && Instant::now() < end {
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

/// Ask all sessions to end when they are idle, one after another.
async fn ask(groups: &[Arc<App>], drain: Duration, open: impl Fn() -> bool) {
    let start = Instant::now();
    while start.elapsed() < drain && open() {
        let part = start.elapsed().as_secs_f64() / drain.as_secs_f64();
        for c in groups.iter().flat_map(|g| &g.conn_ids) {
            if !c.told.load(Relaxed) && turn(*c.key(), c.handle.keeps.load(Relaxed)) <= part {
                // Its queue may be full for a moment.
                c.told.store(c.to.try_send(Msg::Leave(Instant::now())).is_ok(), Relaxed);
            }
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// When this one is too old. Some earlier than others, by up to a tenth, so that those that came together go one by one.
fn due(id: u32, age: Duration) -> Duration {
    age - age.mul_f64(turn(id, false) / SPREAD / 10.0)
}

/// Sessions that are older than `connection_max_age` end when nothing is lost with them. Connection pools open others,
/// which also reach proxies that are new.
pub async fn aged(common: Arc<Common>) {
    loop {
        tokio::time::sleep(Duration::from_millis(500)).await;
        let age = common.cfg.connection_max_age.get();
        if age.is_zero() || common.ending.stopping() {
            continue;
        }
        for g in common.groups.load().iter() {
            for c in &g.conn_ids {
                if c.since.elapsed() > due(*c.key(), age) && !c.aged.load(Relaxed) {
                    c.aged.store(c.to.try_send(Msg::Aged).is_ok(), Relaxed);
                }
            }
        }
    }
}

/// End those that are left. Returns how many.
fn cut(groups: &[Arc<App>]) -> u64 {
    let mut whose: BTreeMap<String, u64> = Default::default();
    for g in groups {
        for c in &g.conn_ids {
            *whose.entry(format!("{} in {}", c.user.lock(), g.cfg.cluster)).or_default() += 1;
            c.cut.notify_one();
        }
    }
    if !whose.is_empty() {
        let text: Vec<_> = whose.iter().map(|(u, n)| format!("{n} of {u}")).collect();
        tracing::warn!("connections that did not finish in time are cut: {}", text.join(", "));
    }
    whose.values().sum()
}

#[cfg(test)]
mod tests {
    #[test]
    fn turns() {
        let mut n = [0; 10];
        for id in 0..10_000u32 {
            let t = super::turn(0x8000_0000 | id, false);
            assert!((0.0..=0.3334).contains(&t));
            n[((t * 30.0) as usize).min(9)] += 1;
        }
        assert!(n.iter().all(|n| (900..1100).contains(n)), "{n:?}");
        assert!(super::turn(1, true) > 0.7);
        let age = std::time::Duration::from_secs(100);
        let all: Vec<_> = (0..1000).map(|id| super::due(id, age).as_secs_f64()).collect();
        assert!(all.iter().all(|t| (89.9..=100.0).contains(t)));
        assert!(all.iter().any(|t| *t < 91.0) && all.iter().any(|t| *t > 99.0));
    }
}
