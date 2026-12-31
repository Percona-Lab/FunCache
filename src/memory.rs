//! The memory of the whole process: `cache.local_size` and `node.size` are what the operating system gives, not only
//! the sum of the results.
//!
//! Results are not all that takes memory: allocators keep pages that are partly free, statistics and buffers grow. Once
//! per second the process is measured. What it uses beyond the results, and has used for some time, is taken from the
//! space for results. So fragmentation costs room in the cache, and not memory of the machine.

use crate::app::{App, Common};
use crate::cache::Local;
use crate::shared::store::Store;
use std::collections::VecDeque;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static ALLOC: tikv_jemallocator::Jemalloc = tikv_jemallocator::Jemalloc;

/// Free memory goes back to the system after a second. That is short enough for little waste, and long enough for buffers
/// to be used again when there is much to do. No separate arena for large buffers: it would give them back at once, which
/// costs 200 page faults for a response of 1 MB. The allocator of glibc kept them in up to 8 arenas per CPU: 200 MB for
/// 20 MB of results.
#[cfg(not(target_env = "msvc"))]
#[repr(transparent)]
pub struct Conf(*const u8);
#[cfg(not(target_env = "msvc"))]
unsafe impl Sync for Conf {}
#[cfg(not(target_env = "msvc"))]
#[unsafe(export_name = "_rjem_malloc_conf")]
pub static CONF: Conf =
    Conf(c"background_thread:true,narenas:4,dirty_decay_ms:1000,muzzy_decay_ms:0,oversize_threshold:0".as_ptr() as _);

/// What the process uses, without files. None if the system does not say.
pub fn process() -> Option<u64> {
    let s = std::fs::read_to_string("/proc/self/status").ok()?;
    let kb = s.lines().find_map(|l| l.strip_prefix("RssAnon:"))?.trim().trim_end_matches(" kB").parse::<u64>().ok()?;
    Some(kb << 10)
}
/// What the program has asked for and not given back.
pub fn allocated() -> Option<u64> {
    #[cfg(not(target_env = "msvc"))]
    {
        tikv_jemalloc_ctl::epoch::advance().ok()?;
        tikv_jemalloc_ctl::stats::allocated::read().ok().map(|n| n as u64)
    }
    #[cfg(target_env = "msvc")]
    None
}

/// Memory for the results of a cache.
trait Space {
    fn size(&self) -> u64;
    fn used(&self) -> u64;
    /// Use only this part of it.
    fn squeeze(&self, part: f64);
}
impl Space for Local {
    fn size(&self) -> u64 {
        self.capacity()
    }
    fn used(&self) -> u64 {
        self.weight()
    }
    fn squeeze(&self, part: f64) {
        self.set_part(part);
    }
}
impl Space for Store {
    fn size(&self) -> u64 {
        self.capacity()
    }
    fn used(&self) -> u64 {
        self.weight()
    }
    fn squeeze(&self, part: f64) {
        self.set_part(part);
    }
}

/// Measured with 100,000 connections: 12 to 14 KB for one of a client and the one to the server. They are no waste, and
/// come on top of the size of the cache.
const CONNECTION: u64 = 14 << 10;
/// The program after its first queries, compared with its start: caches of the allocator for each thread, statistics,
/// buffers. No waste either, and it would leave nothing of a small cache.
const WARM: u64 = 8 << 20;
/// Whatever happens, this part is for results.
const LEAST: f64 = 0.25;
/// The least overhead in so many seconds counts: a large response on its way is not worth throwing out results.
const SECONDS: usize = 10;

#[derive(Default)]
struct Overhead {
    /// At the start, with empty caches: the program itself.
    base: u64,
    last: VecDeque<u64>,
}
impl Overhead {
    fn note(&mut self, process: u64, results: u64, connections: u64) -> u64 {
        self.last.push_back(process.saturating_sub(self.base + results + connections * CONNECTION));
        if self.last.len() > SECONDS {
            self.last.pop_front();
        }
        *self.last.iter().min().unwrap()
    }
}
fn part(size: u64, overhead: u64) -> f64 {
    (1.0 - overhead as f64 / size.max(1) as f64).max(LEAST)
}

/// Memory that is not available for results, as of the last second.
static OVERHEAD: AtomicU64 = AtomicU64::new(0);
pub fn overhead() -> u64 {
    OVERHEAD.load(Relaxed)
}

pub fn watch(common: &Arc<Common>, groups: Vec<Arc<App>>, store: Option<Arc<Store>>) {
    let Some(base) = process() else { return };
    let common = common.clone();
    tokio::spawn(async move {
        let mut o = Overhead { base: base + WARM, ..Default::default() };
        let mut was = 1.0;
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let Some(now) = process() else { return };
            // Groups without a part of their own have the same one.
            let mut locals: Vec<Arc<Local>> = groups.iter().map(|a| a.local()).collect();
            locals.sort_by_key(|l| Arc::as_ptr(l) as usize);
            locals.dedup_by(|a, b| Arc::ptr_eq(a, b));
            let all = || locals.iter().map(|l| &**l as &dyn Space).chain(store.iter().map(|s| &**s as &dyn Space));
            let used = all().map(|s| s.used()).sum();
            let over = o.note(now, used, common.open.load(Relaxed));
            OVERHEAD.store(over, Relaxed);
            let p = part(all().map(|s| s.size()).sum(), over);
            // Not for every page that comes or goes. All of them get it, since a cache may be new.
            if (p - was).abs() > 0.01 {
                was = p;
            }
            all().for_each(|s| s.squeeze(was));
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn overhead_takes_room() {
        let mb = |n: u64| n << 20;
        let mut o = Overhead { base: mb(10), ..Default::default() };
        assert_eq!(o.note(mb(110), mb(90), 0), mb(10));
        // A short peak does not count, a lasting one does.
        assert_eq!(o.note(mb(400), mb(90), 0), mb(10));
        assert_eq!((0..SECONDS).map(|_| o.note(mb(200), mb(90), 0)).last(), Some(mb(100)));
        // Less at once.
        assert_eq!(o.note(mb(120), mb(90), 0), mb(20));
        // Connections are no waste.
        assert_eq!(o.note(mb(100) + 1000 * CONNECTION, mb(90), 1000), 0);
        assert_eq!((part(mb(100), mb(20)), part(mb(100), mb(300)), part(0, 0)), (0.8, LEAST, 1.0));
    }

    #[test]
    fn the_allocator_is_ours() {
        let (Some(a), Some(p)) = (allocated(), process()) else { return };
        let x = vec![1u8; 50 << 20];
        assert!(allocated().unwrap() >= a + (50 << 20) - (8 << 20) && process().unwrap() > p, "{}", x[7]);
    }
}
