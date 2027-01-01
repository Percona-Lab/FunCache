//! The memory of the whole process: `cache.local_size` and `node.size` are what the operating system gives, not only
//! the sum of the results.
//!
//! Results are not all that takes memory: allocators keep pages that are partly free, statistics and buffers grow. Once
//! per second the process is measured. What it uses beyond the results, and has used for some time, is taken from the
//! space for results. So fragmentation costs room in the cache, and not memory of the machine.

use crate::app::Common;
use crate::cache::Local;
use crate::limit::{self, Guard, Stage};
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

/// Free memory goes back to the system now, instead of in a moment.
fn give_back() {
    #[cfg(not(target_env = "msvc"))]
    // SAFETY: nothing is read or written. 4096 means all arenas.
    unsafe {
        let nothing: *mut std::ffi::c_void = std::ptr::null_mut();
        tikv_jemalloc_sys::mallctl(c"arena.4096.purge".as_ptr(), nothing.cast(), nothing.cast(), nothing.cast(), 0);
    }
}

/// Memory in pages that are partly in use, and cannot be given back for that reason.
pub fn holes() -> u64 {
    #[cfg(not(target_env = "msvc"))]
    {
        let used = allocated().unwrap_or(0);
        tikv_jemalloc_ctl::stats::active::read().map_or(0, |n| (n as u64).saturating_sub(used))
    }
    #[cfg(target_env = "msvc")]
    0
}

/// For each place: does it share its page with much free space? Then it should move.
#[cfg(not(target_env = "msvc"))]
fn sparse(places: &[*const u8]) -> Vec<bool> {
    // For each: free places of the same size in its group of pages, how many there are, and the size of the group.
    let mut out = vec![[0usize; 3]; places.len()];
    let mut len = size_of_val(&out[..]);
    // SAFETY: the allocator reads `places`, addresses of memory that is in use, and writes `out`, both with their lengths.
    let r = unsafe {
        tikv_jemalloc_sys::mallctl(
            c"experimental.utilization.batch_query".as_ptr(),
            out.as_mut_ptr().cast(),
            &mut len,
            places.as_ptr() as *mut _,
            size_of_val(places),
        )
    };
    out.iter().map(|[free, all, _]| r == 0 && free * 8 > *all).collect()
}
#[cfg(target_env = "msvc")]
fn sparse(places: &[*const u8]) -> Vec<bool> {
    vec![false; places.len()]
}

/// Results that left the cache leave holes between those that stay. Move these together, so that whole pages get free.
/// It needs no lock for long, and results that are being sent at the moment stay where they are.
fn compact(spaces: &[Arc<dyn Space>]) -> usize {
    // In a thread that does not keep freed memory for itself: it would put the next one into the hole just made.
    #[cfg(not(target_env = "msvc"))]
    let _ = unsafe { tikv_jemalloc_ctl::raw::write(b"thread.tcache.enabled\0", false) };
    spaces.iter().map(|s| s.compact()).sum()
}

/// When to do that. If it helps little, it is tried less often.
#[derive(Default)]
struct Pace {
    wait: u32,
    pause: u32,
}
impl Pace {
    fn now(&mut self, holes: u64, size: u64) -> bool {
        self.wait = self.wait.saturating_sub(1);
        self.wait == 0 && holes > size / 20
    }
    fn done(&mut self, before: u64, after: u64) {
        self.pause = if after < before / 4 * 3 { 1 } else { (self.pause * 2).clamp(2, 64) };
        self.wait = self.pause;
    }
}

/// Memory for the results of a cache.
trait Space: Send + Sync {
    fn compact(&self) -> usize;
    fn size(&self) -> u64;
    fn used(&self) -> u64;
    /// Use only this part of it.
    fn squeeze(&self, part: f64);
}
impl Space for Local {
    fn compact(&self) -> usize {
        self.compact(sparse)
    }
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
    fn compact(&self) -> usize {
        self.compact(sparse)
    }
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

/// Large results that are being collected, to be stored when they are complete.
static COLLECTED: AtomicU64 = AtomicU64::new(0);
static ROOM: AtomicU64 = AtomicU64::new(u64::MAX);
/// Smaller ones do not count.
const LARGE: usize = 64 << 10;
/// All together take at most this part of the cache. What does not fit is passed on without being stored.
pub fn collect_at_most(local_size: u64) {
    ROOM.store(local_size / 4, Relaxed);
}
#[derive(Default)]
pub struct Collecting(u64);
impl Collecting {
    /// The result has grown to this size. False: there is no room for it.
    pub fn grow(&mut self, len: usize) -> bool {
        if len <= LARGE {
            return true;
        }
        if limit::at(Stage::Pass) {
            return false;
        }
        let more = (len as u64).saturating_sub(self.0);
        let all = COLLECTED.fetch_add(more, Relaxed) + more;
        self.0 += more;
        // A single one may always be as large as `max_result`.
        all == self.0 || all <= ROOM.load(Relaxed)
    }
}
impl Drop for Collecting {
    fn drop(&mut self) {
        COLLECTED.fetch_sub(self.0, Relaxed);
    }
}

/// Memory that is not available for results, as of the last second.
static OVERHEAD: AtomicU64 = AtomicU64::new(0);
pub fn overhead() -> u64 {
    OVERHEAD.load(Relaxed)
}

pub fn watch(common: &Arc<Common>, store: Option<Arc<Store>>) {
    let Some(base) = process() else { return };
    let common = common.clone();
    tokio::spawn(async move {
        let mut o = Overhead { base: base + WARM, ..Default::default() };
        let (mut was, mut pace) = (1.0, Pace::default());
        let (mut guard, mut second) = (Guard::default(), std::time::Instant::now());
        loop {
            // With a limit, it must be quick.
            let pause = if common.cfg.memory.limit.is_some() { limit::pause().min(100) } else { 1000 };
            tokio::time::sleep(Duration::from_millis(pause)).await;
            let Some(now) = process() else { return };
            // Groups without a part of their own have the same one.
            let mut locals: Vec<Arc<Local>> = common.groups.load().iter().map(|a| a.local()).collect();
            locals.sort_by_key(|l| Arc::as_ptr(l) as usize);
            locals.dedup_by(|a, b| Arc::ptr_eq(a, b));
            let all: Vec<Arc<dyn Space>> =
                locals.iter().map(|l| l.clone() as _).chain(store.iter().map(|s| s.clone() as _)).collect();
            let all = || all.iter();
            let used = all().map(|s| s.used()).sum();
            let size = all().map(|s| s.size()).sum();
            let most = guard.look(&common.cfg.memory, now, used, size, common.open.load(Relaxed));
            let short = most < was;
            if pause < 1000 && second.elapsed() < Duration::from_secs(1) {
                if short {
                    all().for_each(|s| s.squeeze(most));
                }
                if limit::at(Stage::Only) {
                    give_back();
                }
                continue;
            }
            second = std::time::Instant::now();
            let over = o.note(now, used, common.open.load(Relaxed));
            OVERHEAD.store(over, Relaxed);
            let p = part(size, over);
            // Not for every page that comes or goes. All of them get it, since a cache may be new.
            if (p - was).abs() > 0.01 {
                was = p;
            }
            all().for_each(|s| s.squeeze(was.min(most)));
            let holes = holes();
            if pace.now(holes, size) || short && holes > size / 20 {
                let (all, start) = (all().cloned().collect::<Vec<_>>(), std::time::Instant::now());
                let work = move || std::thread::spawn(move || compact(&all)).join();
                let n = tokio::task::spawn_blocking(work).await.ok().and_then(|r| r.ok()).unwrap_or(0);
                let after = self::holes();
                pace.done(holes, after);
                tracing::debug!(
                    "memory: {n} pieces moved together in {:?}, {} KB between results instead of {}",
                    start.elapsed(),
                    after >> 10,
                    holes >> 10
                );
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn collecting() {
        collect_at_most(4 << 20);
        let (mut a, mut b) = (Collecting::default(), Collecting::default());
        assert!(a.grow(1 << 10) && a.grow(3 << 20), "alone");
        assert!(b.grow(64 << 10) && !b.grow(100 << 10));
        drop((a, b));
        assert!(Collecting::default().grow(1 << 20));
        assert_eq!(COLLECTED.load(Relaxed), 0);
        ROOM.store(u64::MAX, Relaxed);
    }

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

    #[cfg(not(target_env = "msvc"))]
    #[test]
    fn what_is_left_moves_together() {
        let s = Arc::new(Store::new(256 << 20, 1 << 20));
        let end = crate::stats::now_ms() + 600_000;
        let data = |k: u128| vec![k as u8; 100 + k as usize % 700];
        (0..100_000u128).for_each(|k| drop(s.put(k, "g", "u", 1, end, data(k).into())));
        // Nine of ten go.
        let gone: Vec<_> = s.since(0).iter().filter(|i| i.key % 10 > 0).map(|i| (i.key, i.version)).collect();
        s.forget(&gone);
        let alone = || {
            let all = s.since(0);
            let places: Vec<_> = all.iter().map(|i| i.data.as_ptr()).collect();
            sparse(&places).iter().filter(|x| **x).count() as f64 / all.len() as f64
        };
        let before = alone();
        let all: Vec<Arc<dyn Space>> = vec![s.clone()];
        let n = std::thread::spawn(move || compact(&all)).join().unwrap();
        assert!(before > 0.8 && alone() < 0.2 && n > 10_000, "{before} {} {n}", alone());
        assert!(s.since(0).len() == 10_000 && s.since(0).iter().all(|i| i.data[..] == data(i.key)));
    }

    #[test]
    fn when_to_move() {
        let mut p = Pace::default();
        assert!(!p.now(4, 100) && p.now(6, 100));
        p.done(60, 10);
        assert!(p.now(60, 100));
        // Did not help: less often, but it does not stop.
        let mut tries = 0;
        for _ in 0..1000 {
            if p.now(60, 100) {
                p.done(60, 59);
                tries += 1;
            }
        }
        assert!((15..25).contains(&tries), "{tries}");
    }

    #[test]
    fn the_allocator_is_ours() {
        let (Some(a), Some(p)) = (allocated(), process()) else { return };
        let x = vec![1u8; 50 << 20];
        assert!(allocated().unwrap() >= a + (50 << 20) - (8 << 20) && process().unwrap() > p, "{}", x[7]);
    }
}
