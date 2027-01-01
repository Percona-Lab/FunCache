//! What a container may use: the limits that the system keeps, and what FunCache does so that it is not killed for
//! too much memory.

use crate::config::{Limit, Memory};
use crate::stats::now_ms;
use parking_lot::Mutex;
use std::collections::VecDeque;
use std::path::{Path, PathBuf};
use std::sync::OnceLock;
use std::sync::atomic::{AtomicU8, AtomicU32, AtomicU64, Ordering::Relaxed};

/// The group of processes with the smallest limit that we are in.
#[derive(Clone, Debug, PartialEq)]
pub struct Cgroup {
    dir: PathBuf,
    v2: bool,
    pub limit: u64,
}

fn number(f: PathBuf) -> Option<u64> {
    std::fs::read_to_string(f).ok()?.trim().parse().ok()
}
impl Cgroup {
    /// `root`: where the system shows the groups, `own`: the content of `/proc/self/cgroup`.
    fn find(root: &Path, own: &str) -> Option<Cgroup> {
        let path = |of: &str| own.lines().find_map(|l| l.split_once(':')?.1.split_once(':').filter(|x| x.0 == of));
        // Within a container, its group looks like the root.
        let all = |base: PathBuf, p: &str| {
            let full = base.join(p.trim_start_matches('/'));
            let from = if !p.contains("..") && full.is_dir() { full } else { base.clone() };
            from.ancestors().take_while(|d| d.starts_with(&base)).map(Path::to_path_buf).collect::<Vec<_>>()
        };
        let least = |dirs: Vec<PathBuf>, file: &str, v2| {
            let of = |dir: PathBuf| Some(Cgroup { limit: number(dir.join(file))?, dir, v2 });
            // Without a limit, version 1 says something very large.
            dirs.into_iter().filter_map(of).filter(|c| c.limit < 1 << 60).min_by_key(|c| c.limit)
        };
        let new = path("").and_then(|(_, p)| least(all(root.into(), p), "memory.max", true));
        let memory = own.lines().filter_map(|l| l.split_once(':')?.1.split_once(':'));
        let memory = memory.into_iter().find(|(of, _)| of.split(',').any(|x| x == "memory"));
        new.or_else(|| least(all(root.join("memory"), memory?.1), "memory.limit_in_bytes", false))
    }
    pub fn own() -> Option<Cgroup> {
        Cgroup::find(Path::new("/sys/fs/cgroup"), &std::fs::read_to_string("/proc/self/cgroup").ok()?)
    }
    /// What counts for the limit and cannot simply be dropped, like content of files. Also what the system needs for
    /// connections.
    fn used(&self) -> Option<u64> {
        let stat = std::fs::read_to_string(self.dir.join("memory.stat")).ok()?;
        let of = |k: &str| {
            let v = stat.lines().find_map(|l| l.strip_prefix(k)?.strip_prefix(' ')?.parse::<u64>().ok());
            v.unwrap_or(0)
        };
        Some(if self.v2 {
            let files = of("file").saturating_sub(of("shmem")) + of("slab_reclaimable");
            number(self.dir.join("memory.current"))?.saturating_sub(files)
        } else {
            let files = of("total_cache").saturating_sub(of("total_shmem"));
            number(self.dir.join("memory.usage_in_bytes"))?.saturating_sub(files)
        })
    }
}

/// Memory of the machine, or what the container may use of it.
pub fn machine() -> Option<u64> {
    let m = std::fs::read_to_string("/proc/meminfo").ok();
    let all = m.and_then(|m| m.split_whitespace().nth(1)?.parse::<u64>().ok()).map(|k| k * 1024);
    Cgroup::own().map(|c| c.limit).into_iter().chain(all).min()
}

/// How close it is.
#[derive(Clone, Copy, Debug, Default, PartialEq, PartialOrd)]
#[repr(u8)]
pub enum Stage {
    #[default]
    Fine,
    /// No refreshes ahead of time, and no copies for another server.
    Only,
    /// Large results are passed on without being collected for the cache, and queries for the database wait a moment.
    Pass,
    /// No new connections.
    Full,
}
/// Caches leave this part of the limit free, for what comes suddenly.
const CACHES: f64 = 0.80;
const STAGES: [(f64, Stage); 3] = [(0.95, Stage::Full), (0.92, Stage::Pass), (0.88, Stage::Only)];
/// A stage ends this much below where it begins.
const BACK: f64 = 0.03;

static STAGE: AtomicU8 = AtomicU8::new(0);
/// Limit, and what counts for it.
static NOW: [AtomicU64; 2] = [AtomicU64::new(0), AtomicU64::new(0)];
/// When it was short the last time, what to say about it, and when connections were refused the last time.
static SHORT: Mutex<(u64, String, u64)> = Mutex::new((0, String::new(), 0));

pub fn at(s: Stage) -> bool {
    STAGE.load(Relaxed) >= s as u8
}
pub fn now() -> Option<(u64, u64)> {
    let [limit, used] = &NOW;
    (limit.load(Relaxed) > 0).then(|| (limit.load(Relaxed), used.load(Relaxed)))
}
/// Before a query for the database: wait a moment if there is hardly any memory, until others have their results.
pub async fn turn() {
    let begin = std::time::Instant::now();
    while at(Stage::Pass) && begin.elapsed() < LONGEST {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
}
const LONGEST: std::time::Duration = std::time::Duration::from_secs(1);
/// What is wrong, and whether clients notice. Short times count for a while, so that somebody can see them.
pub fn problem() -> Option<(String, bool)> {
    let s = SHORT.lock();
    let now = now_ms();
    (s.0 + 10_000 > now).then(|| (s.1.clone(), s.2 + 10_000 > now))
}

/// Looks several times per second.
#[derive(Default)]
pub struct Guard {
    cgroup: Option<Option<Cgroup>>,
    said: bool,
    /// Memory for other things than results.
    others: VecDeque<(u64, u64)>,
    stage: u8,
    /// Which part of the caches was allowed the last time, and when.
    part: Option<(u64, f64)>,
    /// The worst that the log knows of, and when it was short the last time.
    logged: (Stage, u64),
}
/// How often to look, in milliseconds. Thousands of results can arrive at the same moment.
pub fn pause() -> u64 {
    now().map_or(1000, |(limit, used)| if used > limit / 2 { 20 } else { 100 })
}
/// The system may hold this part of the limit for connections: what has arrived and we have not read, and what clients
/// have not taken yet.
const SOCKETS: u64 = 16;
static WINDOW: AtomicU32 = AtomicU32::new(0);
/// How many bytes may wait so in each direction of a connection. 0: as many as the system finds best.
pub fn window() -> u32 {
    WINDOW.load(Relaxed)
}
/// The same for how much to read at once.
pub fn chunk(most: usize) -> usize {
    match window() {
        0 => most,
        w => most.min(w as usize),
    }
}

impl Guard {
    /// Which part of their size caches may use. `results`: what they have now, `size`: what they were given.
    pub fn look(&mut self, m: &Memory, process: u64, results: u64, size: u64, connections: u64) -> f64 {
        let cgroup = self.cgroup.get_or_insert_with(Cgroup::own);
        let limit = match m.limit {
            None => None,
            Some(Limit::Size(s)) => Some(s.0),
            Some(Limit::Auto) => cgroup.as_ref().map(|c| c.limit),
        };
        if !std::mem::replace(&mut self.said, true) && m.limit.is_some() {
            match limit {
                Some(l) => tracing::info!("memory: at most {} MB", l >> 20),
                None => tracing::warn!("memory.limit = \"auto\": there is no limit for this container or service"),
            }
        }
        let Some(limit) = limit else {
            NOW[0].store(0, Relaxed);
            STAGE.store(0, Relaxed);
            WINDOW.store(0, Relaxed);
            self.said = m.limit.is_some();
            return 1.0;
        };
        // For a limit that only we know, only our process counts.
        let group = cgroup.as_ref().filter(|c| m.limit == Some(Limit::Auto) || c.limit <= limit);
        let used = group.and_then(|c| c.used()).unwrap_or(process).max(process);
        NOW[0].store(limit, Relaxed);
        NOW[1].store(used, Relaxed);
        // In powers of two, so that it seldom changes. With less than the smallest, connections wait for each other:
        // segments on the same machine have 64 KB.
        let window = (limit / SOCKETS / connections.max(1)).clamp(64 << 10, 4 << 20);
        WINDOW.store(1 << window.ilog2(), Relaxed);
        let (part, stage) = self.step(now_ms(), limit, used, results, size);
        self.stage = stage as u8;
        STAGE.store(stage as u8, Relaxed);
        self.say(stage, used, limit);
        if stage > Stage::Fine || part < 0.5 {
            let text = format!(
                "{} of {} MB are in use; caches may use {} MB instead of {}",
                used >> 20,
                limit >> 20,
                (size as f64 * part) as u64 >> 20,
                size >> 20
            );
            let mut s = SHORT.lock();
            *s = (now_ms(), text, if stage == Stage::Full { now_ms() } else { s.2 });
        }
        part
    }

    /// In the log: when it gets worse, and when all has been well for a minute. It can change many times per second.
    fn say(&mut self, stage: Stage, used: u64, limit: u64) {
        let text = format!("memory: {} of {} MB are in use", used >> 20, limit >> 20);
        let what = match stage {
            Stage::Fine => "",
            Stage::Only => "no refreshes and no mirroring",
            Stage::Pass => {
                "also, large results are not collected for the cache, and queries for the database wait a moment"
            }
            Stage::Full => "also, no new connections",
        };
        if stage > self.logged.0 {
            tracing::warn!("{text}: {what}, whenever it is so much");
            self.logged.0 = stage;
        } else if self.logged.0 > Stage::Fine && stage == Stage::Fine && self.logged.1 + 60_000 < now_ms() {
            tracing::info!("{text}, enough for a minute");
            self.logged.0 = stage;
        }
        if stage > Stage::Fine {
            self.logged.1 = now_ms();
        }
    }

    fn step(&mut self, now: u64, limit: u64, used: u64, results: u64, size: u64) -> (f64, Stage) {
        let others = used.saturating_sub(results);
        self.others.push_back((now, others));
        while self.others.front().is_some_and(|x| x.0 + 2000 <= now) {
            self.others.pop_front();
        }
        let full = used as f64 / limit as f64;
        let was = self.stage;
        let on = |(from, s): &&(f64, Stage)| full >= *from || *s as u8 <= was && full >= *from - BACK;
        let stage = STAGES.iter().find(on).map_or(Stage::Fine, |x| x.1);
        // The least of two seconds: what left the cache goes back to the system a moment later. Otherwise, one result
        // that makes room would cost the next one its place, and so on. But not when it is urgent.
        let least = self.others.iter().map(|x| x.1).min().unwrap_or(0);
        let others = if stage > Stage::Fine { others } else { least };
        let room = (limit as f64 * CACHES) as u64;
        let part = (room.saturating_sub(others) as f64 / size.max(1) as f64).clamp(0.01, 1.0);
        // Smaller at once, and larger again within 20 seconds.
        let part = self.part.map_or(part, |(at, p)| part.min(p + now.saturating_sub(at) as f64 / 20_000.0));
        self.part = Some((now, part));
        (part, stage)
    }
}

/// How busy this process is, from 0 to 1: its processor time, as a part of what it may use.
pub fn busy() -> f64 {
    static LAST: OnceLock<Mutex<(std::time::Instant, f64, f64)>> = OnceLock::new();
    let Some(used) = cpu_seconds() else { return 0.0 };
    let last = LAST.get_or_init(|| Mutex::new((std::time::Instant::now(), used, 0.0)));
    let mut l = last.lock();
    let time = l.0.elapsed().as_secs_f64();
    // Several may ask, and all should get the average of some seconds.
    if time >= 5.0 {
        *l = (std::time::Instant::now(), used, ((used - l.1) / time / cpus()).clamp(0.0, 1.0));
    }
    l.2
}
fn cpu_seconds() -> Option<f64> {
    // In nanoseconds, since the process began.
    let mut t = std::mem::MaybeUninit::<libc::timespec>::uninit();
    // SAFETY: the system writes the whole structure if it returns 0.
    let t =
        unsafe { (libc::clock_gettime(libc::CLOCK_PROCESS_CPUTIME_ID, t.as_mut_ptr()) == 0).then(|| t.assume_init()) }?;
    Some(t.tv_sec as f64 + t.tv_nsec as f64 / 1e9)
}
/// Processors that it may use, also parts of one.
pub fn cpus() -> f64 {
    static N: OnceLock<f64> = OnceLock::new();
    *N.get_or_init(|| {
        let all = std::thread::available_parallelism().map_or(1, |n| n.get()) as f64;
        // The library rounds the limit of a container.
        let max = std::fs::read_to_string("/sys/fs/cgroup/cpu.max").ok().and_then(|t| {
            let (quota, period) = t.trim().split_once(' ')?;
            Some(quota.parse::<f64>().ok()? / period.parse::<f64>().ok()?)
        });
        max.map_or(all, |m| m.min(all)).max(0.01)
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn limits_of_the_system() {
        let d = std::env::temp_dir().join(format!("fc-cgroup-{}", std::process::id()));
        let put = |f: &str, t: &str| {
            let f = d.join(f);
            std::fs::create_dir_all(f.parent().unwrap()).unwrap();
            std::fs::write(f, t).unwrap();
        };
        // Version 2: the pod has less than the container.
        put("pod/memory.max", "1000000\n");
        put("pod/c/memory.max", "max\n");
        put("pod/c/x/memory.max", "2000000\n");
        put("pod/memory.current", "900000");
        put("pod/memory.stat", "anon 500000\nfile 300000\nshmem 100000\nsock 7\nslab_reclaimable 50000\n");
        let c = Cgroup::find(&d, "0::/pod/c/x\n").unwrap();
        assert_eq!((c.limit, c.used()), (1_000_000, Some(650_000)));
        // Seen from inside, and no limit.
        assert_eq!(Cgroup::find(&d.join("pod"), "0::/\n").unwrap().limit, 1_000_000);
        assert_eq!(Cgroup::find(&d.join("pod"), "0::/../elsewhere\n").unwrap().limit, 1_000_000);
        assert_eq!(Cgroup::find(&d.join("pod/c"), "0::/\n"), None);
        // Version 1.
        put("one/memory/docker/a/memory.limit_in_bytes", "3000000\n");
        put("one/memory/memory.limit_in_bytes", "9223372036854771712\n");
        put("one/memory/docker/a/memory.usage_in_bytes", "2000000\n");
        put("one/memory/docker/a/memory.stat", "cache 1\ntotal_cache 400000\ntotal_shmem 0\n");
        let c = Cgroup::find(&d.join("one"), "5:cpu,cpuacct:/docker/a\n4:memory:/docker/a\n0::/\n").unwrap();
        assert_eq!((c.limit, c.used(), c.v2), (3_000_000, Some(1_600_000), false));
        assert_eq!(Cgroup::find(&d.join("one"), "4:memory:/\n"), None);
        std::fs::remove_dir_all(d).unwrap();
    }

    #[test]
    fn caches_first_and_connections_last() {
        let mut g = Guard::default();
        let mut now = 0;
        let mut step = |used, results| {
            now += 100;
            let r = g.step(now, 1000, used, results, 500);
            g.stage = r.1 as u8;
            ((r.0 * 100.0).round() / 100.0, r.1)
        };
        assert_eq!(step(300, 200), (1.0, Stage::Fine));
        // Much else for a moment does not count, for longer it does.
        assert_eq!(step(850, 300), (1.0, Stage::Fine));
        assert_eq!((0..20).map(|_| step(850, 300)).last(), Some((0.5, Stage::Fine)));
        // If it is urgent, at once.
        assert_eq!(step(890, 300), (0.42, Stage::Only));
        assert_eq!(step(930, 300).1, Stage::Pass);
        assert_eq!(step(960, 300).1, Stage::Full);
        // Not back and forth.
        assert_eq!(step(930, 300).1, Stage::Full);
        assert_eq!(step(910, 300).1, Stage::Pass);
        assert_eq!(step(860, 300).1, Stage::Only);
        assert_eq!(step(840, 300).1, Stage::Fine);
        // Back to the whole size little by little.
        assert!(step(300, 200).0 < 0.5);
        assert!((0..50).map(|_| step(300, 200)).last().unwrap().0 < 0.8);
        assert_eq!((0..100).map(|_| step(300, 200)).last(), Some((1.0, Stage::Fine)));
        assert_eq!(step(2000, 0), (0.01, Stage::Full));
    }

    #[test]
    fn processors() {
        assert!(cpus() > 0.0 && cpu_seconds().unwrap() >= 0.0 && (0.0..=1.0).contains(&busy()));
        assert!(machine().unwrap() > 1 << 20);
    }

    /// The limits in the documentation leave caches their whole size.
    #[test]
    fn documented_limits_are_enough() {
        let text = include_str!("../docs/running.md").split("| Limit of the container, at least |").nth(1).unwrap();
        let mb = |t: &str| serde_json::from_value::<crate::config::Size>(t.into()).unwrap().0 as f64 / 1048576.0;
        let rows = text.lines().skip(2).take_while(|l| l.starts_with('|')).map(|l| {
            let c: Vec<_> = l.trim_matches('|').split('|').map(str::trim).collect();
            let connections: f64 = c[1].replace(',', "").parse().unwrap();
            // As measured with TLS on both sides, in KB.
            assert!(mb(c[2]) * CACHES > mb(c[0]) + 15.0 + connections * 0.057, "{l}");
        });
        assert_eq!(rows.count(), 4);
    }
}
