//! Traffic mirroring: SELECTs of clients also run on another server, for example to test it with real load.
//!
//! Clients never wait for it. Their threads only copy the query and hand it to one task, which owns the queue and the
//! connections, and runs with its helpers in threads of their own with a low priority. What the other server cannot
//! take is dropped and counted. Results are read and thrown away.
//!
//! A transaction of a client is one there, too: with a connection for itself, from its start to its end, so that
//! snapshots live as long as those of the client.

use crate::cache::{Cmd, Ctx};
use crate::config::{self, MirrorQueries, Protocol};
use crate::live::Live;
use crate::log_in;
use crate::mysql::backend::{Backend, Exec};
use crate::sql::{Block, scan};
use crate::stats::{Digest, add, inc, now_ms};
use crate::topology::Server;
use crate::{mongo, mysql, pgsql};
use anyhow::{Context, Result, bail};
use bytes::Bytes;
use parking_lot::Mutex;
use serde::Deserialize;
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, LazyLock, OnceLock};
use std::time::{Duration, Instant};
use tokio::runtime::Runtime;
use tokio::sync::mpsc::{UnboundedReceiver, UnboundedSender, unbounded_channel};
use tokio::sync::watch;

/// A connection to the other server.
enum Link {
    My(mysql::mirror::Link),
    Pg(pgsql::mirror::Link),
    Mongo(mongo::mirror::Link),
}
impl Link {
    fn fits(&self, c: &Arc<Ctx>) -> bool {
        match self {
            Link::My(l) => l.fits(c),
            Link::Pg(l) => l.fits(c),
            Link::Mongo(_) => true,
        }
    }
    /// Can it be brought into this state?
    fn convertible(&self, c: &Ctx) -> bool {
        match self {
            Link::My(l) => l.convertible(c),
            Link::Pg(l) => l.convertible(c),
            Link::Mongo(_) => true,
        }
    }
    /// Not closed by the server.
    fn alive(&self) -> bool {
        match self {
            Link::My(l) => l.alive(),
            Link::Pg(l) => l.alive(),
            Link::Mongo(l) => l.alive(),
        }
    }
    /// Which server this is.
    async fn id(&mut self) -> Option<String> {
        match self {
            Link::My(l) => l.id().await,
            Link::Pg(l) => l.id().await,
            Link::Mongo(l) => l.id().await,
        }
    }
    async fn begin(&mut self, j: &Job, snapshot: bool, level: Level, limit: Duration) -> Result<(Exec, String)> {
        match self {
            Link::My(l) => l.begin(&j.ctx, snapshot, level, limit).await,
            Link::Pg(l) => l.begin(&j.ctx, level, limit).await,
            Link::Mongo(_) => bail!(NO_TRANSACTIONS),
        }
    }
    async fn level(&mut self, level: &'static str) -> Result<()> {
        match self {
            // There it counts for the next transaction only.
            Link::My(_) | Link::Mongo(_) => Ok(()),
            Link::Pg(l) => l.level(level).await,
        }
    }
    async fn end(&mut self, rollback: bool) -> Result<(Exec, String)> {
        match self {
            Link::My(l) => l.end(rollback).await,
            Link::Pg(l) => l.end(rollback).await,
            Link::Mongo(_) => bail!(NO_TRANSACTIONS),
        }
    }
    async fn run(&mut self, j: &Job, cmd: &Cmd, limit: Duration, inside: bool) -> Result<(Exec, String)> {
        match self {
            Link::My(l) => l.run(&j.ctx, cmd, limit, inside).await,
            Link::Pg(l) => l.run(&j.ctx, cmd, j.named, limit, inside).await,
            Link::Mongo(l) => l.run(cmd, limit).await,
        }
    }
    fn refused(&mut self) -> Vec<(String, String)> {
        match self {
            Link::My(l) => std::mem::take(&mut l.refused),
            Link::Pg(l) => std::mem::take(&mut l.refused),
            Link::Mongo(_) => vec![],
        }
    }
}
/// Clients may send the commands of one over different connections, and do several at once over the same.
const NO_TRANSACTIONS: &str = "transactions of MongoDB are not mirrored, only their queries, each by itself";

/// Isolation level, if the client has chosen one.
pub type Level = Option<&'static str>;

const MAX_PATTERNS: usize = 5_000;
const IDLE: Duration = Duration::from_secs(60);
/// A server that does not answer is tried again after this time, then after twice as long, and so on.
const RETRY: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(30)];
/// How many waiting queries to look through for one that fits the state of a connection.
const LOOK: usize = 32;
const COLLECT: Duration = Duration::from_millis(1);

/// Why a query was not sent on purpose.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Skip {
    /// FOR UPDATE and the like would only hold locks there.
    LockingRead,
    /// INTO OUTFILE and the like.
    SelectInto,
    /// GET_LOCK(), SLEEP(), LAST_INSERT_ID(): about this session, or not a load.
    SessionFunction,
    Variable,
    Unparsed,
    TemporaryTable,
    /// The other server cannot be brought into the same state.
    SessionState,
    /// 16 MB or more.
    TooLong,
    /// PostgreSQL: sent together with others before the answers came, in a way that is only passed on.
    Pipeline,
    /// The limit of memory is near.
    MemoryShort,
}
const SKIPS: [&str; 10] = [
    "locking_read",
    "select_into",
    "session_function",
    "variable",
    "unparsed",
    "temporary_table",
    "session_state",
    "too_long",
    "pipeline",
    "memory_short",
];
impl Skip {
    pub fn of(b: Block) -> Option<Skip> {
        Some(match b {
            Block::LockingRead => Skip::LockingRead,
            Block::SelectInto => Skip::SelectInto,
            Block::SessionFunction => Skip::SessionFunction,
            Block::SessionVariable => Skip::Variable,
            Block::Unparsed => Skip::Unparsed,
            _ => return None,
        })
    }
}

/// Why a query was dropped.
#[derive(Clone, Copy)]
enum Lost {
    /// More than mirror.max_memory was waiting.
    Full,
    /// Waited longer than mirror.max_wait.
    Late,
    /// No server could be reached.
    Unreachable,
    /// Was waiting when mirroring was switched off.
    Off,
    /// Its transaction was dropped, or its connection was lost.
    Transaction,
}
const LOST: [&str; 5] = ["full", "late", "unreachable", "switched_off", "transaction"];

/// A query that may be mirrored, before it is known whether it is a miss.
pub struct Offer {
    pub ctx: Arc<Ctx>,
    pub digest: Arc<Digest>,
    pub cmd: Cmd,
    /// Of a prepared statement that has a name. Others are prepared each time.
    pub named: bool,
}

struct Job {
    ctx: Arc<Ctx>,
    digest: Arc<Digest>,
    what: What,
    named: bool,
    since: Instant,
    /// What the database had done for this pattern before: time and queries.
    before: (u64, u64),
    _room: Room,
}
enum What {
    Query(Cmd),
    Transaction { snapshot: bool, level: Level, steps: Option<Steps> },
}

/// What happens in a transaction, in this order.
enum Step {
    Query(Job),
    /// Changed at the start of the transaction.
    Level(&'static str),
    End {
        digest: Option<Arc<Digest>>,
        rollback: bool,
    },
}
/// Counts what is not done.
struct Steps(UnboundedReceiver<Step>, Arc<Mirror>);
impl Drop for Steps {
    fn drop(&mut self) {
        self.0.close();
        while let Ok(s) = self.0.try_recv() {
            if let Step::Query(_) = s {
                self.1.lose(Lost::Transaction);
            }
        }
    }
}

/// How a transaction starts.
pub struct Begin {
    pub ctx: Arc<Ctx>,
    /// Of the statement of the client. None: with autocommit = 0 there is none.
    pub digest: Option<Arc<Digest>>,
    pub snapshot: bool,
    pub level: Level,
}
/// The open transaction of a client, there. Ends when it is dropped.
pub struct Trx {
    /// One for each time that it is sent. None: it is not in the chosen part.
    copies: Vec<UnboundedSender<Step>>,
    /// There was no room for so many of them.
    lost: u32,
    pub level: Level,
    /// The statement that ends it now.
    pub end: Option<(Arc<Digest>, bool)>,
}
impl Trx {
    /// The client has changed the isolation level after the start.
    pub fn set_level(&mut self, l: &'static str) {
        if self.level != Some(l) {
            self.level = Some(l);
            self.copies.iter().for_each(|c| _ = c.send(Step::Level(l)));
        }
    }
}
impl Drop for Trx {
    fn drop(&mut self) {
        let (digest, rollback) = self.end.take().map_or((None, false), |(d, r)| (Some(d), r));
        for c in &self.copies {
            let _ = c.send(Step::End { digest: digest.clone(), rollback });
        }
    }
}

fn own(sql: &str) -> Arc<Digest> {
    Arc::new(Digest::new(sql.as_bytes(), &scan(sql.as_bytes(), false)))
}
/// For transactions that start or end without a statement.
static STARTS: LazyLock<Arc<Digest>> = LazyLock::new(|| own("START TRANSACTION"));
static ENDS: LazyLock<Arc<Digest>> = LazyLock::new(|| own("COMMIT"));
fn so_far(d: &Digest) -> (u64, u64) {
    (d.c.backend_us.load(Relaxed), d.c.backend_calls.load(Relaxed))
}

/// What runs, for the statistics.
struct About<'a> {
    server: usize,
    digest: &'a Arc<Digest>,
    before: (u64, u64),
    example: &'a [u8],
    db: &'a str,
    /// Not BEGIN or COMMIT.
    query: bool,
}
#[derive(PartialEq)]
enum Ran {
    Well,
    WithError,
    /// The connection cannot be used any more.
    Lost,
}

/// Memory of a query, until it is done.
struct Room(Arc<AtomicU64>, u64);
impl Drop for Room {
    fn drop(&mut self) {
        self.0.fetch_sub(self.1, Relaxed);
    }
}

enum Event {
    /// A connection is free again, or gone.
    Free {
        server: usize,
        link: Option<Box<Link>>,
        /// The server was asked for a new connection. Did it agree?
        opened: Option<bool>,
    },
    Off,
}

#[derive(Default)]
struct Numbers {
    skipped: [AtomicU64; SKIPS.len()],
    lost: [AtomicU64; LOST.len()],
    done: AtomicU64,
    failed: AtomicU64,
    us: AtomicU64,
    waiting: AtomicU64,
    running: AtomicU64,
    /// Transactions: open now, finished, of these with an error, time, and the longest.
    trx: [AtomicU64; 5],
}

struct Failure {
    /// A number, or the five characters of PostgreSQL.
    code: Value,
    message: String,
    example: String,
    database: String,
    at: u64,
}
struct Pattern {
    digest: Arc<Digest>,
    /// Of the first query.
    before: (u64, u64),
    done: u64,
    failed: u64,
    us: u64,
    max_us: u64,
    last: Option<Failure>,
}

/// One of mirror.address.
struct Target {
    server: Arc<Server>,
    error: Mutex<Option<(String, u64)>>,
    connections: AtomicU64,
    done: AtomicU64,
    failed: AtomicU64,
    us: AtomicU64,
}

pub struct Mirror {
    cfg: Live<config::Mirror>,
    protocol: Protocol,
    group: String,
    backend: Backend,
    targets: Vec<Target>,
    /// Of the primary, so that queries do not run there twice.
    real: std::sync::Weak<Backend>,
    on: AtomicBool,
    percent: AtomicU32,
    misses: AtomicBool,
    transactions: AtomicBool,
    off: watch::Sender<()>,
    /// Another one has taken its place, and it ends with what it has begun.
    retired: AtomicBool,
    turn: AtomicU32,
    bytes: Arc<AtomicU64>,
    to: UnboundedSender<Job>,
    events: UnboundedSender<Event>,
    n: Numbers,
    patterns: Mutex<HashMap<u64, Pattern>>,
    /// Settings of sessions that the server refuses, with its message.
    refused: Mutex<BTreeMap<String, String>>,
}

/// Threads for all server groups together.
fn runtime() -> Result<&'static Runtime> {
    static R: OnceLock<Runtime> = OnceLock::new();
    if let Some(r) = R.get() {
        return Ok(r);
    }
    let r = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .thread_name("mirror")
        .on_thread_start(|| {
            // Clients come first when the CPUs are busy.
            #[cfg(target_os = "linux")]
            unsafe {
                // Not only a low priority: whoever serves clients takes the CPU at once.
                let p: libc::sched_param = std::mem::zeroed();
                if libc::sched_setscheduler(0, libc::SCHED_IDLE, &p) != 0 {
                    libc::setpriority(libc::PRIO_PROCESS, libc::gettid() as libc::id_t, 19);
                }
            }
        })
        .enable_all()
        .build()?;
    Ok(R.get_or_init(|| r))
}

/// What can be changed while it runs.
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Change {
    pub on: Option<bool>,
    pub percent: Option<u32>,
    pub queries: Option<MirrorQueries>,
    pub transactions: Option<bool>,
}

impl Mirror {
    fn servers(c: &config::Mirror) -> config::Backend {
        config::Backend { address: c.address.clone(), tls: c.tls, ca: c.ca.clone(), ..Default::default() }
    }
    /// Can these settings be used?
    pub fn check(c: &config::Mirror) -> Result<()> {
        if !c.address.0.is_empty() {
            Backend::check(&Self::servers(c)).context("mirror")?;
        }
        Ok(())
    }

    /// None if it is not configured.
    pub fn new(all: &config::Config, real: &Arc<Backend>) -> Result<Option<Arc<Self>>> {
        let cfg = all.mirror.clone();
        if cfg.address.0.is_empty() {
            return Ok(None);
        }
        let backend = Self::servers(&cfg);
        let own = config::Config { protocol: all.protocol, backend, mirror: Default::default(), ..Default::default() };
        let backend = Backend::new(&own).context("mirror")?;
        let servers = backend.servers.servers.load_full();
        let targets = servers.iter().cloned();
        let targets = targets
            .map(|server| Target {
                server,
                error: Default::default(),
                connections: Default::default(),
                done: Default::default(),
                failed: Default::default(),
                us: Default::default(),
            })
            .collect();
        let (to, jobs) = unbounded_channel();
        let (events, news) = unbounded_channel();
        let m = Arc::new(Mirror {
            protocol: all.protocol,
            group: all.cluster.clone(),
            backend,
            targets,
            real: Arc::downgrade(real),
            on: AtomicBool::new(cfg.percent > 0),
            percent: AtomicU32::new(cfg.percent),
            misses: AtomicBool::new(cfg.queries == MirrorQueries::Misses),
            transactions: AtomicBool::new(cfg.transactions && all.protocol != Protocol::Mongodb),
            off: watch::Sender::new(()),
            retired: AtomicBool::new(false),
            turn: AtomicU32::new(0),
            bytes: Default::default(),
            to,
            events,
            n: Default::default(),
            patterns: Default::default(),
            refused: Default::default(),
            cfg: Live::new(cfg),
        });
        runtime()?.spawn(dispatch(m.clone(), jobs, news));
        tracing::info!("server group {}: SELECTs are mirrored to {}", m.group, m.cfg.address);
        Ok(Some(m))
    }

    /// Are these settings so different that it takes another one?
    pub fn replaced_by(&self, new: &config::Mirror) -> bool {
        let rest = |c: &config::Mirror| {
            let c = config::Mirror { percent: 0, queries: MirrorQueries::All, transactions: true, ..c.clone() };
            format!("{c:?}")
        };
        rest(&self.cfg) != rest(new)
    }
    /// The settings that can change while it runs.
    pub fn apply(&self, new: &config::Mirror) {
        let now = &self.cfg;
        // Only what is different in the file: the rest may have been changed since.
        if now.percent != new.percent {
            self.switch(new.percent > 0);
            self.percent.store(new.percent, Relaxed);
        }
        if now.queries != new.queries {
            self.misses.store(new.queries == MirrorQueries::Misses, Relaxed);
        }
        if now.transactions != new.transactions {
            self.transactions.store(new.transactions && self.protocol != Protocol::Mongodb, Relaxed);
        }
        self.cfg.set(new.clone());
    }
    /// What waits is dropped, and it ends.
    pub fn retire(&self) {
        self.retired.store(true, Relaxed);
        self.on.store(false, Relaxed);
        let _ = self.events.send(Event::Off);
        self.off.send_replace(());
    }
    pub fn read_ca(&self) -> Result<()> {
        self.backend.read_ca()
    }

    pub fn on(&self) -> bool {
        self.on.load(Relaxed)
    }
    /// Only queries that run on the database, not those that the cache answers?
    pub fn only_misses(&self) -> bool {
        self.misses.load(Relaxed)
    }
    /// Are BEGIN and COMMIT sent, too? Otherwise each query runs by itself.
    pub fn transactions(&self) -> bool {
        self.transactions.load(Relaxed)
    }
    pub fn skip(&self, why: Skip) {
        inc(&self.n.skipped[why as usize]);
    }
    fn lose(&self, why: Lost) {
        inc(&self.n.lost[why as usize]);
    }

    pub fn change(&self, c: &Change) -> Result<()> {
        if let Some(p) = c.percent {
            anyhow::ensure!(
                (1..=config::MAX_MIRROR_PERCENT).contains(&p),
                "percent: 1 to {}",
                config::MAX_MIRROR_PERCENT
            );
            self.percent.store(p, Relaxed);
        }
        if let Some(q) = c.queries {
            self.misses.store(q == MirrorQueries::Misses, Relaxed);
        }
        if let Some(t) = c.transactions {
            anyhow::ensure!(!t || self.protocol != Protocol::Mongodb, NO_TRANSACTIONS);
            self.transactions.store(t, Relaxed);
        }
        if let Some(on) = c.on {
            if on && self.percent.load(Relaxed) == 0 {
                self.percent.store(100, Relaxed);
            }
            self.switch(on);
        }
        Ok(())
    }
    fn switch(&self, on: bool) {
        if self.on.swap(on, Relaxed) != on {
            tracing::info!("server group {}: mirroring switched {}", self.group, if on { "on" } else { "off" });
        }
        if !on {
            let _ = self.events.send(Event::Off);
            self.off.send_replace(());
        }
    }

    /// How often to send the next query, for the percentage to be right in the long run.
    fn copies(&self) -> u32 {
        let p = self.percent.load(Relaxed);
        // Steps of the golden ratio: evenly spread, and out of step with queries that come in turns.
        let more = p % 100 > 0 && {
            let x = self.turn.fetch_add(0x9E37_79B9, Relaxed);
            (x as u64 * 100) >> 32 < (p % 100) as u64
        };
        p / 100 + more as u32
    }

    fn room(&self, size: usize) -> Option<Room> {
        let size = (size + size_of::<Job>() + 64) as u64;
        let room = Room(self.bytes.clone(), size);
        let fits = self.bytes.fetch_add(size, Relaxed) + size <= self.cfg.max_memory.0;
        if !fits {
            self.lose(Lost::Full);
        }
        fits.then_some(room)
    }

    /// Hand over a query, in the transaction or by itself. Never waits.
    pub fn send(&self, o: Offer, trx: Option<&Trx>) {
        let n = trx.map_or_else(|| self.copies(), |t| t.copies.len() as u32);
        trx.iter().for_each(|t| (0..t.lost).for_each(|_| self.lose(Lost::Transaction)));
        if n == 0 {
            return;
        }
        // What came from the client is a piece of a larger buffer, which would stay in memory with it.
        let copy = |b: &Bytes| Bytes::copy_from_slice(b);
        let (cmd, len) = match &o.cmd {
            Cmd::Query(q) => (Cmd::Query(copy(q)), q.len()),
            // The text belongs to the prepared statement.
            Cmd::Stmt { sql, exec } => (Cmd::Stmt { sql: sql.clone(), exec: copy(exec) }, exec.len()),
        };
        let before = so_far(&o.digest);
        for i in 0..n as usize {
            let Some(_room) = self.room(len) else { continue };
            let (ctx, digest) = (o.ctx.clone(), o.digest.clone());
            let (what, since) = (What::Query(cmd.clone()), Instant::now());
            let job = Job { ctx, digest, what, named: o.named, since, before, _room };
            match trx {
                None => _ = self.to.send(job),
                Some(t) if t.copies[i].send(Step::Query(job)).is_err() => self.lose(Lost::Transaction),
                Some(_) => {}
            }
        }
    }

    /// A client has started a transaction. The chosen part is a part of the transactions, each with all its queries.
    pub fn begin(self: &Arc<Self>, b: Begin) -> Trx {
        let mut t = Trx { copies: vec![], lost: 0, level: b.level, end: None };
        let digest = b.digest.unwrap_or_else(|| STARTS.clone());
        for _ in 0..self.copies() {
            let Some(_room) = self.room(0) else {
                t.lost += 1;
                continue;
            };
            let (to, steps) = unbounded_channel();
            t.copies.push(to);
            let what =
                What::Transaction { snapshot: b.snapshot, level: b.level, steps: Some(Steps(steps, self.clone())) };
            let (ctx, digest, before) = (b.ctx.clone(), digest.clone(), so_far(&digest));
            let _ = self.to.send(Job { ctx, digest, what, named: false, since: Instant::now(), before, _room });
        }
        t
    }

    fn finished(&self, a: &About, us: u64, error: Option<(u32, String)>) {
        if a.query {
            let t = &self.targets[a.server];
            for (all, one, n) in [
                (&self.n.done, &t.done, 1),
                (&self.n.failed, &t.failed, error.is_some() as u64),
                (&self.n.us, &t.us, us),
            ] {
                add(all, n);
                add(one, n);
            }
        }
        let mut all = self.patterns.lock();
        if all.len() >= MAX_PATTERNS && !all.contains_key(&a.digest.id) {
            return;
        }
        let p = all.entry(a.digest.id).or_insert_with(|| Pattern {
            digest: a.digest.clone(),
            before: a.before,
            done: 0,
            failed: 0,
            us: 0,
            max_us: 0,
            last: None,
        });
        // They do not finish in the order in which they came.
        p.before = (p.before.0.min(a.before.0), p.before.1.min(a.before.1));
        p.done += 1;
        p.us += us;
        p.max_us = p.max_us.max(us);
        if let Some((code, message)) = error {
            p.failed += 1;
            let example = match self.protocol {
                Protocol::Mongodb => mongo::bson::show(a.example, 4096),
                _ => String::from_utf8_lossy(&a.example[..a.example.len().min(4096)]).into_owned(),
            };
            let code = if self.protocol == Protocol::Postgresql && code > 0 {
                json!(pgsql::exchange::code(code))
            } else {
                json!(code)
            };
            p.last = Some(Failure { code, message, example, database: a.db.into(), at: now_ms() });
        }
    }

    /// Connect, and make sure that it is another server.
    async fn open(&self, server: usize, c: &Ctx) -> Result<Box<Link>> {
        let t = &self.targets[server];
        let go = async {
            let b = &self.backend;
            let account = self.cfg.login();
            let mut l = match self.protocol {
                Protocol::Mysql => {
                    Link::My(log_in!(account, |u, p| mysql::mirror::Link::open(b, &t.server, u, p, c.caps).await)?)
                }
                Protocol::Postgresql => {
                    Link::Pg(log_in!(account, |u, p| pgsql::mirror::Link::open(b, &t.server, u, p, &c.db).await)?)
                }
                Protocol::Mongodb => {
                    Link::Mongo(log_in!(account, |u, p| mongo::mirror::Link::open(b, &t.server, u, p).await)?)
                }
            };
            let real = self.real.upgrade().and_then(|r| r.servers.now().primary.clone());
            let id = real.and_then(|p| p.seen.load().facts.as_ref().map(|f| f.id.clone())).filter(|i| !i.is_empty());
            if let Some(id) = id {
                let mine = l.id().await;
                anyhow::ensure!(mine.is_none_or(|m| m != id), "this is the database itself, not another server");
            }
            anyhow::Ok(Box::new(l))
        };
        let r = tokio::time::timeout(2 * self.backend.cfg.connect_timeout.get(), go).await;
        let r = r.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer during the login")));
        let mut error = t.error.lock();
        match &r {
            Ok(_) if error.take().is_some() => {
                tracing::info!(server = t.server.address, "mirror: {} answers again", t.server.address)
            }
            Ok(_) => {}
            Err(e) => {
                let text = format!("{e:#}");
                if error.as_ref().is_none_or(|o| o.0 != text) {
                    tracing::warn!(server = t.server.address, "mirror: {}: {text}", t.server.address);
                }
                let since = error.as_ref().map_or(now_ms(), |o| o.1);
                *error = Some((text, since));
            }
        }
        r
    }

    /// Run one query or transaction. The connection comes back if it can be used again.
    async fn work(self: Arc<Self>, server: usize, link: Option<Box<Link>>, mut job: Job) {
        let mut opened = None;
        let mut link = match link {
            Some(l) => Some(l),
            None => {
                let l = self.open(server, &job.ctx).await;
                opened = Some(l.is_ok());
                l.ok()
            }
        };
        if let Some(l) = &mut link {
            let trx = match &mut job.what {
                What::Query(_) => None,
                What::Transaction { snapshot, level, steps } => steps.take().map(|s| (*snapshot, *level, s)),
            };
            let fine = match trx {
                None => self.query(server, l, &job, false).await,
                Some((snapshot, level, mut steps)) => {
                    let (c, limit) = (&job.ctx, self.cfg.timeout.get());
                    let a = About {
                        server,
                        digest: &job.digest,
                        before: job.before,
                        example: job.digest.text.as_bytes(),
                        db: &c.db,
                        query: false,
                    };
                    let t0 = Instant::now();
                    let [open, done, failed, time, longest] = &self.n.trx;
                    inc(open);
                    let begun = self.timed(&a, l.begin(&job, snapshot, level, limit)).await;
                    let fine = begun == Ran::Well && self.follow(server, l, &c.db, &mut steps).await;
                    open.fetch_sub(1, Relaxed);
                    let us = t0.elapsed().as_micros() as u64;
                    inc(done);
                    add(failed, !fine as u64);
                    add(time, us);
                    longest.fetch_max(us, Relaxed);
                    // What it is after a transaction that went wrong is not certain.
                    fine
                }
            };
            for (sql, why) in l.refused() {
                let mut all = self.refused.lock();
                if all.len() < 100 {
                    all.insert(sql, why);
                }
            }
            if !fine {
                link = None;
            }
        } else {
            self.lose(Lost::Unreachable);
        }
        // Before the connection is seen as free, so that memory for the next query is, too.
        drop(job);
        let _ = self.events.send(Event::Free { server, link, opened });
    }

    /// Do what the client does in its transaction, up to the end. false: something went wrong with the transaction.
    async fn follow(&self, server: usize, l: &mut Link, db: &str, steps: &mut Steps) -> bool {
        let mut off = self.off.subscribe();
        if !self.on() {
            return false;
        }
        loop {
            let step = tokio::select! {
                s = steps.0.recv() => s,
                _ = off.changed() => return false,
            };
            let (digest, rollback) = match step {
                // It has fallen behind the client. This keeps it from lasting much longer than there.
                Some(Step::Query(j)) if j.since.elapsed() > self.cfg.max_wait.get() => {
                    self.lose(Lost::Late);
                    continue;
                }
                Some(Step::Query(j)) => {
                    if !self.query(server, l, &j, true).await {
                        return false;
                    }
                    continue;
                }
                Some(Step::Level(level)) => {
                    let r = tokio::time::timeout(self.cfg.timeout.get(), l.level(level)).await;
                    if !matches!(r, Ok(Ok(()))) {
                        return false;
                    }
                    continue;
                }
                Some(Step::End { digest, rollback }) => (digest, rollback),
                None => (None, false),
            };
            let digest = digest.unwrap_or_else(|| ENDS.clone());
            let (before, example) = (so_far(&digest), digest.text.as_bytes());
            let a = About { server, digest: &digest, before, example, db, query: false };
            return self.timed(&a, l.end(rollback)).await == Ran::Well;
        }
    }

    /// false: the connection is lost.
    async fn query(&self, server: usize, l: &mut Link, j: &Job, inside: bool) -> bool {
        let What::Query(cmd) = &j.what else { return true };
        let (Cmd::Query(sql) | Cmd::Stmt { sql, .. }) = cmd;
        let a = About { server, digest: &j.digest, before: j.before, example: sql, db: &j.ctx.db, query: true };
        self.timed(&a, l.run(j, cmd, self.cfg.timeout.get(), inside)).await != Ran::Lost
    }

    async fn timed(&self, a: &About<'_>, f: impl Future<Output = Result<(Exec, String)>>) -> Ran {
        inc(&self.n.running);
        let t0 = Instant::now();
        // The server is asked to end long queries itself. This is for the case that it does not.
        let r = tokio::time::timeout(self.cfg.timeout.get() + Duration::from_secs(1), f).await;
        let waited = t0.elapsed().as_micros() as u64;
        let (us, error, ran) = match r {
            Err(_) => (waited, Some((0, "no answer within mirror.timeout".into())), Ran::Lost),
            Ok(Err(e)) => (
                waited,
                Some((
                    match self.protocol {
                        Protocol::Mysql => 2013,
                        Protocol::Postgresql => pgsql::exchange::number("08006"),
                        Protocol::Mongodb => 6,
                    },
                    format!("{e:#}"),
                )),
                Ran::Lost,
            ),
            Ok(Ok((x, message))) => match x.error {
                Some(e) => (x.us, Some((e, message)), Ran::WithError),
                None => (x.us, None, Ran::Well),
            },
        };
        self.finished(a, us, error);
        self.n.running.fetch_sub(1, Relaxed);
        ran
    }

    /// `full`: also messages and examples, which have values from queries.
    pub fn status(&self, full: bool) -> Value {
        let g = |c: &AtomicU64| c.load(Relaxed);
        let named = |names: &[&str], v: &[AtomicU64]| -> Value {
            names.iter().zip(v).map(|(k, c)| (k.to_string(), json!(g(c)))).collect::<serde_json::Map<_, _>>().into()
        };
        let avg = |us: u64, n: u64| us.checked_div(n).map(|x| x as f64 / 1000.0);
        let mut patterns: Vec<(u64, Value)> = self
            .patterns
            .lock()
            .values()
            .map(|p| {
                let c = &p.digest.c;
                let us = c.backend_us.load(Relaxed).saturating_sub(p.before.0);
                let calls = c.backend_calls.load(Relaxed).saturating_sub(p.before.1);
                let mut v = json!({
                    "id": p.digest.id_text, "text": p.digest.text, "finished": p.done, "failed": p.failed,
                    "avg_ms": avg(p.us, p.done), "max_ms": p.max_us as f64 / 1000.0, "database_avg_ms": avg(us, calls),
                });
                if let Some(f) = &p.last {
                    v["last_error"] = json!({ "code": f.code, "at": f.at, "database": f.database });
                    if full {
                        v["last_error"]["message"] = json!(f.message);
                        v["last_error"]["example"] = json!(f.example);
                    }
                }
                (p.us, v)
            })
            .collect();
        // Those that fail first, then by time.
        patterns.sort_by_key(|(us, v)| std::cmp::Reverse((v["failed"].as_u64(), *us)));
        let n = &self.n;
        let servers: Vec<_> = self
            .targets
            .iter()
            .map(|t| {
                let e = t.error.lock();
                json!({
                    "address": t.server.address,
                    "version": t.server.info.load().as_ref().map(|i| i.version.clone()),
                    "connections": g(&t.connections),
                    "finished": g(&t.done), "failed": g(&t.failed), "avg_ms": avg(g(&t.us), g(&t.done)),
                    "error": e.as_ref().map(|e| &e.0),
                    "since": e.as_ref().map(|e| e.1),
                })
            })
            .collect();
        let mut v = json!({
            "configured": true,
            "server_group": self.group,
            "on": self.on(),
            "percent": self.percent.load(Relaxed),
            "queries": if self.only_misses() { "misses" } else { "all" },
            "servers": servers,
            "finished": g(&n.done), "failed": g(&n.failed), "run_ms": g(&n.us) as f64 / 1000.0,
            "running": g(&n.running), "waiting": g(&n.waiting),
            "waiting_bytes": self.bytes.load(Relaxed), "max_connections": self.cfg.connections,
            "transactions": {
                "mirrored": self.transactions(), "open": g(&n.trx[0]), "finished": g(&n.trx[1]), "failed": g(&n.trx[2]),
                "avg_ms": avg(g(&n.trx[3]), g(&n.trx[1])), "max_ms": g(&n.trx[4]) as f64 / 1000.0,
            },
            "dropped": named(&LOST, &n.lost),
            "skipped": named(&SKIPS, &n.skipped),
            "patterns": patterns.into_iter().map(|p| p.1).collect::<Vec<_>>(),
        });
        let refused = self.refused.lock();
        if full && !refused.is_empty() {
            v["settings_refused"] = json!(*refused);
        }
        v
    }
}

/// What the dispatcher knows of a server.
#[derive(Default)]
struct Place {
    open: usize,
    /// Of these, with a query or transaction.
    busy: usize,
    /// When something was started there last; larger is later.
    last: u64,
    /// Failed: not before this time, and then only one attempt.
    retry: Option<(Instant, Duration)>,
    trying: bool,
}

impl Place {
    /// May it be asked for a connection now?
    fn answers(&self) -> bool {
        self.retry.is_none_or(|(at, _)| at <= Instant::now() && !self.trying)
    }
}

struct Free {
    server: usize,
    link: Box<Link>,
    since: Instant,
}

/// The one task that decides what runs where.
async fn dispatch(m: Arc<Mirror>, mut jobs: UnboundedReceiver<Job>, mut events: UnboundedReceiver<Event>) {
    let mut d = Dispatcher {
        queue: VecDeque::new(),
        idle: vec![],
        started: 0,
        places: m.targets.iter().map(|_| Place::default()).collect(),
        m,
    };
    let mut quiet = true;
    loop {
        // To wake this task for each query would cost the client more than all the rest. So while there are queries, it
        // looks for them every millisecond instead.
        let nap = tokio::time::sleep(if quiet && d.queue.is_empty() { Duration::from_secs(5) } else { COLLECT });
        let (event, mut job) = tokio::select! {
            e = events.recv() => (e, None),
            j = jobs.recv(), if quiet => (None, j),
            _ = nap => (None, None),
        };
        match event {
            Some(Event::Free { server, link, opened }) => {
                d.back(server, link, opened);
                d.fill();
            }
            Some(Event::Off) => {
                while jobs.try_recv().is_ok() {
                    d.m.lose(Lost::Off);
                }
                d.queue.drain(..).for_each(|_| d.m.lose(Lost::Off));
                d.close_idle(Duration::ZERO);
            }
            None => {
                quiet = true;
                while let Some(j) = job.take().or_else(|| jobs.try_recv().ok()) {
                    quiet = false;
                    d.add(j);
                }
                d.close_idle(IDLE);
                d.fill();
            }
        }
        d.forget_late();
        d.m.n.waiting.store(d.queue.len() as u64, Relaxed);
        if d.m.retired.load(Relaxed) && d.m.n.running.load(Relaxed) == 0 {
            return;
        }
    }
}

struct Dispatcher {
    m: Arc<Mirror>,
    queue: VecDeque<Job>,
    idle: Vec<Free>,
    places: Vec<Place>,
    started: u64,
}

impl Dispatcher {
    fn add(&mut self, j: Job) {
        // The order counts: if others wait, there is no free connection.
        let j = if self.queue.is_empty() && !self.late(&j) { self.place(j) } else { Some(j) };
        self.queue.extend(j);
    }
    fn late(&self, j: &Job) -> bool {
        let late = j.since.elapsed() > self.m.cfg.max_wait.get();
        if late {
            self.m.lose(Lost::Late);
        }
        late
    }
    fn forget_late(&mut self) {
        while self.queue.front().is_some_and(|j| self.late(j)) {
            self.queue.pop_front();
        }
    }
    fn close_idle(&mut self, after: Duration) {
        let (stay, go): (Vec<_>, Vec<_>) =
            std::mem::take(&mut self.idle).into_iter().partition(|i| i.since.elapsed() < after);
        self.idle = stay;
        go.into_iter().for_each(|i| self.gone(i.server));
    }
    fn gone(&mut self, server: usize) {
        self.places[server].open -= 1;
        self.m.targets[server].connections.store(self.places[server].open as u64, Relaxed);
    }

    /// Start the queries that wait, as far as there are connections.
    fn fill(&mut self) {
        while let Some(front) = self.queue.front() {
            if self.late(front) {
                self.queue.pop_front();
                continue;
            }
            // One that needs no change of the session saves time, but nobody should wait for that too long.
            let hurry = front.since.elapsed() > self.m.cfg.max_wait.get() / 2;
            let look = if hurry { 0 } else { LOOK };
            let fits = |j: &Job| self.idle.iter().any(|i| i.link.fits(&j.ctx));
            let at = self.queue.iter().take(look).position(fits).unwrap_or(0);
            let Some(j) = self.queue.remove(at) else { return };
            if let Some(j) = self.place(j) {
                self.queue.insert(at, j);
                return;
            }
        }
    }

    /// Run it, or give it back if there is no free connection.
    fn place(&mut self, j: Job) -> Option<Job> {
        self.close_dead();
        // The server with the least to do; with the same, in turns.
        let mut order: Vec<usize> = (0..self.places.len()).collect();
        order.sort_by_key(|i| (self.places[*i].busy, self.places[*i].last));
        let share = self.share();
        for s in order {
            if let Some(at) = self.idle.iter().rposition(|i| i.server == s && i.link.fits(&j.ctx)) {
                let i = self.idle.swap_remove(at);
                self.start(s, Some(i.link), j);
                return None;
            }
            let other = self.idle.iter().position(|i| i.server == s && i.link.convertible(&j.ctx));
            let other = other.or_else(|| self.idle.iter().position(|i| i.server == s));
            let all: usize = self.places.iter().map(|p| p.open).sum();
            let room = self.places[s].open < share && all < self.m.cfg.connections;
            if room && self.places[s].answers() {
                self.open(s, j);
                return None;
            }
            if let Some(at) = other {
                let i = self.idle.swap_remove(at);
                if i.link.convertible(&j.ctx) {
                    self.start(s, Some(i.link), j);
                    return None;
                }
                self.gone(s);
                if self.places[s].answers() {
                    self.open(s, j);
                    return None;
                }
            }
        }
        if self.places.iter().all(|p| p.open == 0) {
            // Nothing will become free.
            self.m.lose(Lost::Unreachable);
            return None;
        }
        Some(j)
    }

    /// Forget connections that the server has closed meanwhile.
    fn close_dead(&mut self) {
        while let Some(at) = self.idle.iter().position(|i| !i.link.alive()) {
            let i = self.idle.swap_remove(at);
            self.gone(i.server);
        }
    }

    /// How many connections each server may have, of those that answer or are to be tried again: that needs one, too.
    fn share(&self) -> usize {
        let now = Instant::now();
        let n = self.places.iter().filter(|p| p.retry.is_none_or(|(at, _)| at <= now)).count();
        self.m.cfg.connections.div_ceil(n.max(1))
    }
    fn open(&mut self, server: usize, j: Job) {
        let p = &mut self.places[server];
        p.open += 1;
        p.trying = p.retry.is_some();
        self.m.targets[server].connections.store(p.open as u64, Relaxed);
        self.start(server, None, j);
    }
    fn start(&mut self, server: usize, link: Option<Box<Link>>, j: Job) {
        self.started += 1;
        let p = &mut self.places[server];
        (p.busy, p.last) = (p.busy + 1, self.started);
        tokio::spawn(self.m.clone().work(server, link, j));
    }

    fn back(&mut self, server: usize, link: Option<Box<Link>>, opened: Option<bool>) {
        let (p, now) = (&mut self.places[server], Instant::now());
        p.busy -= 1;
        match opened {
            Some(true) => (p.retry, p.trying) = (None, false),
            // Others that were on the way when the first one failed say nothing new.
            Some(false) if p.trying || p.retry.is_none() => {
                let wait = p.retry.map_or(RETRY[0], |(_, w)| (w * 2).min(RETRY[1]));
                (p.retry, p.trying) = (Some((now + wait, wait)), false);
            }
            _ => {}
        }
        match link {
            // More than its share: another server answers again, and needs them.
            Some(link) if self.m.on() && self.places[server].open <= self.share() => {
                self.idle.push(Free { server, link, since: now })
            }
            _ => self.gone(server),
        }
    }
}

pub struct ServerFigures {
    pub address: String,
    pub available: bool,
    pub connections: u64,
    pub finished: u64,
    pub failed: u64,
    pub us: u64,
}
/// For the page of metrics.
pub struct Figures {
    pub finished: u64,
    pub failed: u64,
    pub running: u64,
    pub waiting: u64,
    pub on: bool,
    pub dropped: Vec<(&'static str, f64)>,
    pub skipped: Vec<(&'static str, f64)>,
    /// Transactions open now, finished, of these failed, and their time.
    pub transactions: [u64; 4],
    pub servers: Vec<ServerFigures>,
}
impl Mirror {
    pub fn figures(&self) -> Figures {
        let n = &self.n;
        let g = |c: &AtomicU64| c.load(Relaxed);
        Figures {
            finished: g(&n.done),
            failed: g(&n.failed),
            running: g(&n.running),
            waiting: g(&n.waiting),
            on: self.on(),
            dropped: LOST.iter().zip(&n.lost).map(|(k, c)| (*k, g(c) as f64)).collect(),
            skipped: SKIPS.iter().zip(&n.skipped).map(|(k, c)| (*k, g(c) as f64)).collect(),
            transactions: std::array::from_fn(|i| g(&n.trx[i])),
            servers: self
                .targets
                .iter()
                .map(|t| ServerFigures {
                    address: t.server.address.clone(),
                    available: t.error.lock().is_none(),
                    connections: g(&t.connections),
                    finished: g(&t.done),
                    failed: g(&t.failed),
                    us: g(&t.us),
                })
                .collect(),
        }
    }
}

/// Can a connection in the state of `a` run queries of `b` as they are?
pub fn fits(a: &Arc<Ctx>, b: &Arc<Ctx>) -> bool {
    // Users do not matter: all queries run as the user of the mirror.
    Arc::ptr_eq(a, b) || (a.charset, a.caps, &a.db, &a.set_log) == (b.charset, b.caps, &b.db, &b.set_log)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn percent() {
        let mut c = config::Config::default();
        c.mirror.address = config::Addresses(vec!["127.0.0.1:1".into()]);
        c.mirror.user = "x".into();
        let real = Arc::new(Backend::new(&c).unwrap());
        let m = Mirror::new(&c, &real).unwrap().unwrap();
        for p in [1, 10, 50, 99, 100, 250] {
            m.percent.store(p, Relaxed);
            let n: u32 = (0..10_000).map(|_| m.copies()).sum();
            assert!(n.abs_diff(p * 100) <= 2, "{p}%: {n}");
            // Also of every fifth query.
            let n: u32 = (0..50_000).map(|i| (i, m.copies())).filter(|x| x.0 % 5 == 0).map(|x| x.1).sum();
            assert!(n.abs_diff(p * 100) <= 5, "{p}% of every fifth: {n}");
        }
        assert!(m.change(&Change { on: None, percent: Some(0), queries: None, transactions: None }).is_err());
        c.mirror.address = Default::default();
        assert!(Mirror::new(&c, &real).unwrap().is_none());
    }
}
