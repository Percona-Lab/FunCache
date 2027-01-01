//! One client connection and its server connection.
//!
//! Requests that end with Sync, and simple queries, are handled one at a time: they can be answered from the cache.
//! Everything else (COPY, pipelines with Flush, very long statements) goes through the pump, and is looked at only for
//! what it does to the session.

use super::exchange::{self, Run, Seen, ask, exchange, messages, number, rerun, set, settings};
use super::login::{self, DENIED, Wish};
use super::names::{ANYTHING, Functions, Names, READS, VOLATILE, last_part, path};
use super::pump::{Event, Pump};
use super::sql::{self, Bound, Fx};
use super::wire::{Grabbed, MAX_REQUEST, Startup, build, error, fatal, message, parse_error};
use crate::app::{App, Handle, Msg, Open};
use crate::cache::{Cmd, Ctx, Entry, exact};
use crate::limiter::Work;
use crate::mirror::Skip;
use crate::mysql::backend::{Exec, ServerInfo, Want};
use crate::mysql::session::Port;
use crate::mysql::wire::Conn;
use crate::net::{Peer, Sock};
use crate::policy::{InTransaction, No, RunLimit};
use crate::query::{self, Core, Fault, Member, Placed, Protocol, Refusal, enter_database, first16};
use crate::sql::{Block, Directive, Kind, Scan, session_directive, session_value};
use crate::stats::{Client, Digest, Doing, add, inc, now_ms};
use crate::tenants::Refused;
use crate::topology::{Opened, Server};
use anyhow::{Context, Result, bail};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::io::AsyncWriteExt;
use tokio::sync::{Notify, mpsc};

const FULL: &str = "53300";
const GONE: &str = "57P01";
const MAX_SETTINGS: usize = 100;
/// Hints for all queries of the session. A setting that only we know, which has no effect on results.
const HINT: &str = "sqlcache.hint";

/// A prepared statement.
struct Stmt {
    /// The message, to prepare it later.
    parse: Bytes,
    sql: Bytes,
    types: Bytes,
    digest: Arc<Digest>,
    directive: Option<Directive>,
    canon: [u8; 32],
    fx: Vec<Fx>,
    bound: Option<Bound>,
    /// The server has it. Not if the first answer came from the cache.
    sent: bool,
}

#[derive(Clone, PartialEq)]
struct Setting {
    name: String,
    sql: String,
    chained: bool,
    local: bool,
}

/// statement_timeout in ms: what the client or the server has set, and what is in force. None = unknown.
#[derive(Clone, Copy, Default)]
struct Limit {
    own: Option<u64>,
    now: Option<u64>,
}

/// To go back to if the transaction is rolled back.
struct Saved {
    log: Vec<Setting>,
    opaque: bool,
    limit: Limit,
}

/// What the last search_path means, which hardly ever changes.
#[derive(Default)]
struct Parsed {
    text: String,
    user: String,
    path: Option<Arc<[String]>>,
}

struct Session {
    q: Core,
    client: Conn,
    back: Conn,
    doing: Client,
    /// Process id on the server.
    pid: u32,
    /// I = idle, T = in a transaction, E = in a failed transaction.
    state: u8,
    /// Settings that the server reports.
    reported: BTreeMap<String, String>,
    /// Settings that came with the login; None = not understood.
    initial: Option<Vec<(String, String)>>,
    raw: Bytes,
    log: Vec<Setting>,
    saved: Option<Saved>,
    limit: Limit,
    /// search_path, if we had to ask.
    asked: Option<Arc<[String]>>,
    parsed: parking_lot::Mutex<Parsed>,
    /// There is no schema with the name of the user, so that others can have the same results. Only for users in a group.
    no_schema: bool,
    /// Functions that were called and that we could not ask about yet.
    unsure: BTreeSet<String>,
    epoch: u64,
    stmts: HashMap<Bytes, Stmt>,
    /// The server still has an unnamed statement that the client does not have any more.
    leftover: bool,
    about: Option<Arc<Ctx>>,
    /// The current request prepares this statement.
    prepares: Option<Bytes>,
    /// It is about a prepared statement with a name.
    named: bool,
    /// What the current query needs is not known.
    unfit: bool,
    /// Between two requests.
    calm: bool,
    replication: bool,
    jobs: mpsc::Receiver<Msg>,
    reads: bool,
    leaving: bool,
    /// It is older than `connection_max_age`.
    aged: bool,
    _key: Option<Key>,
    _member: Member,
    _at: Placed,
    _open: Opened,
}

/// While the session exists, its query can be cancelled.
struct Key(Arc<App>, Bytes);
impl Drop for Key {
    fn drop(&mut self) {
        self.0.common.cancel.remove(&self.1);
    }
}

pub async fn serve(port: Arc<Port>, sock: Sock, mut peer: Peer) {
    let mut client = Conn::new(sock);
    let id = port.groups[0].common.conn_id();
    let login = tokio::time::timeout(Duration::from_secs(30), async {
        match login::first(&port, &mut client, &mut peer).await? {
            Wish::Session(s) => begin(&port, &mut client, s, peer, id).await,
            Wish::Nothing => Ok(None),
        }
    });
    let begun = match login.await {
        Ok(Ok(Some(b))) => b,
        Ok(Ok(None)) => return login::close(&mut client).await,
        Ok(Err(e)) => return tracing::debug!("{peer}: login: {e:#}"),
        Err(_) => return tracing::debug!("{peer}: login timed out"),
    };
    let mut s = begun(client);
    let app = s.q.app.clone();
    let cut = Arc::new(Notify::new());
    let open = Open {
        id: s.pid,
        server: s.q.server.clone(),
        user: s.q.user.clone().into(),
        reads: port.reads,
        to: s.q.handle.jobs.clone(),
        handle: s.q.handle.clone(),
        wrong_since: AtomicU64::new(0),
        told: AtomicBool::new(false),
        since: Instant::now(),
        aged: AtomicBool::new(false),
        cut: cut.clone(),
    };
    crate::log::session(&app.cfg.cluster, &s.q.user, id);
    app.conn_ids.insert(id, open);
    // The servers may have changed during the login.
    s.leaving = app.conn_ids.get(&id).is_some_and(|o| !app.right_server(&o));
    if app.suspended(&s.q.user) {
        cut.notify_one();
    }
    let r = tokio::select! {
        // First, so that a suspended user gets no further answer.
        biased;
        _ = cut.notified() => {
            // Not into the middle of something else.
            if s.calm {
                let _ = s.client.send(&fatal(GONE, "terminating connection: suspended, or the server is gone, or FunCache is stopping (FunCache)")).await;
            }
            Ok(())
        }
        r = s.run() => r,
    };
    app.conn_ids.remove(&id);
    s.q.unregister();
    if let Err(e) = r {
        tracing::debug!("{peer}: {e:#}");
    }
    login::close(&mut s.client).await;
}

/// Connect to the server and log in. The rest of the session gets the client's connection at the end.
async fn begin(
    port: &Port,
    client: &mut Conn,
    start: Startup,
    peer: Peer,
    id: u32,
) -> Result<Option<impl FnOnce(Conn) -> Session + use<>>> {
    let user = &start.user;
    let Some(app) = port.only().or_else(|| port.group_of(user)) else {
        client.send(&fatal(DENIED, &format!("no server group for user \"{user}\" (FunCache)"))).await?;
        return Ok(None);
    };
    let common = &app.common;
    let member = Member::new(app.clone());
    if common.open.load(Relaxed) > common.cfg.max_connections as u64 || member.full() {
        inc(&app.reg.t().too_many_connections);
        client.send(&fatal(FULL, "sorry, too many clients already (FunCache)")).await?;
        return Ok(None);
    }
    let mut tried: Vec<Arc<Server>> = vec![];
    let (server, mut back) = loop {
        let go = async {
            let s = app.backend.choose(port.reads, app.cfg.reads.fallback, &tried).await?;
            let c = login::connect(&app.backend, &s).await;
            anyhow::Ok((s, c))
        };
        let e = match go.await {
            Ok((s, Ok(c))) => break (s, c),
            // Another replica may work.
            Ok((s, Err(e))) if port.reads && tried.len() < 3 && !tried.iter().any(|t| Arc::ptr_eq(t, &s)) => {
                tracing::warn!(server = s.address, "{}: {e:#}", app.cfg.cluster);
                tried.push(s);
                continue;
            }
            Ok((_, Err(e))) | Err(e) => e,
        };
        tracing::warn!("{}: {e:#}", app.cfg.cluster);
        client.send(&fatal("57P03", "FunCache cannot reach the PostgreSQL server")).await?;
        return Ok(None);
    };
    let (at, open) = (Placed::new(server.clone()), Opened::new(&server));
    back.send(&start.raw).await?;
    let Some(ok) = login::relay(app, client, &mut back, user, peer).await? else { return Ok(None) };
    let seat = match app.seat(user) {
        Ok(s) => s,
        Err(why) => {
            let (code, text) = match why {
                Refused::TooMany => {
                    inc(&app.reg.t().too_many_connections);
                    (FULL, format!("too many connections for user \"{user}\" (FunCache)"))
                }
                Refused::Suspended => (DENIED, format!("user \"{user}\" is suspended (FunCache)")),
            };
            client.send(&fatal(code, &text)).await?;
            return Ok(None);
        }
    };
    client.send(&ok).await?;
    // The server describes the session, until it is ready.
    let (mut pid, mut key, mut told) = (0, None, vec![]);
    let state = loop {
        let m = message(&mut back).await?.context("server closed the connection during login")?;
        match m[0] {
            // The same key for the client, so that pg_backend_pid() and the like mean what they say.
            b'K' if m.len() > 9 => {
                pid = u32::from_be_bytes(m[5..9].try_into()?);
                let k = m.slice(5..);
                common.cancel.insert(k.clone(), (app.clone(), server.clone()));
                key = Some(Key(app.clone(), k));
            }
            b'S' => told.extend(parameter(&m[5..])),
            b'E' => tracing::info!("{peer}: login of {user:?} refused: {}", parse_error(&m).1),
            _ => {}
        }
        client.send(&m).await?;
        match m[0] {
            b'Z' => break *m.get(5).context("bad message")?,
            b'E' => return Ok(None),
            _ => {}
        }
    };
    note(&server, &told);
    let (app, reads) = (app.clone(), port.reads);
    Ok(Some(move |client: Conn| {
        let (tx, jobs) = mpsc::channel(1);
        let handle = Handle { idle_since: AtomicU64::new(0), keeps: AtomicBool::new(false), jobs: tx };
        let db = start.database().to_string();
        let no = ["", "false", "off", "no", "0"];
        let mut s = Session {
            doing: Client::new(app.clone()),
            q: Core::new(app, server, start.user.clone(), db, seat, id, handle),
            client,
            back,
            pid,
            state,
            reported: BTreeMap::new(),
            initial: settings(&start),
            replication: start.get("replication").is_some_and(|r| !no.contains(&r.to_lowercase().as_str())),
            raw: start.raw,
            log: vec![],
            saved: None,
            limit: Limit::default(),
            asked: None,
            parsed: Default::default(),
            no_schema: false,
            unsure: Default::default(),
            epoch: 0,
            stmts: HashMap::new(),
            leftover: false,
            about: None,
            prepares: None,
            named: false,
            unfit: false,
            calm: true,
            jobs,
            reads,
            leaving: false,
            aged: false,
            _key: key,
            _member: member,
            _at: at,
            _open: open,
        };
        s.report(told);
        s.rekey();
        s
    }))
}

fn parameter(m: &[u8]) -> Option<(String, String)> {
    let mut w = m.split(|b| *b == 0).map(|w| String::from_utf8_lossy(w).into_owned());
    Some((w.next()?, w.next()?))
}

/// Remember the version of the server.
pub fn note(s: &Server, parameters: &[(String, String)]) {
    if let Some((_, v)) = parameters.iter().find(|p| p.0 == "server_version") {
        let version = format!("PostgreSQL {v}");
        if s.info.load().as_ref().is_none_or(|i| i.version != version) {
            tracing::info!(server = s.address, "{} is {version}", s.address);
            s.info.store(Some(Arc::new(ServerInfo { version, caps: 0, charset: 0, plugin: String::new() })));
        }
    }
}

/// What the client sends next.
#[derive(Debug, PartialEq)]
enum Next {
    /// Not complete.
    More,
    /// This many bytes, which get one ReadyForQuery.
    One(usize),
    /// One statement is prepared and described, with Flush at the end.
    Prepare(usize),
    /// Something that is not handled as a whole.
    Pass,
    Quit,
}
fn next(b: &[u8]) -> Next {
    let (mut at, mut kinds) = (0, vec![]);
    while let Some(h) = b.get(at..at + 5) {
        let end = at + 1 + u32::from_be_bytes(h[1..].try_into().unwrap()) as usize;
        if end < at + 5 || end > MAX_REQUEST {
            return Next::Pass;
        }
        let one = if end <= b.len() { Next::One(end) } else { Next::More };
        match h[0] {
            b'Q' if at == 0 => return one,
            b'X' if at == 0 => return Next::Quit,
            b'S' => return one,
            b'H' if kinds == b"P" || kinds == b"PD" => return if one == Next::More { one } else { Next::Prepare(end) },
            b'P' | b'B' | b'D' | b'E' | b'C' => at = end,
            _ => return Next::Pass,
        }
        kinds.push(h[0]);
        if one == Next::More {
            return one;
        }
    }
    Next::More
}

/// Character sets in which a second byte can look like a quote or backslash. Results would also depend on them in
/// ways that the scanner does not see.
fn unsafe_encoding(s: &str) -> bool {
    let s = s.to_uppercase();
    ["SJIS", "BIG5", "GBK", "UHC", "GB18030", "JOHAB", "SHIFT"].iter().any(|c| s.contains(c))
}

/// A name that ends with 0, and the rest.
fn cstr(b: &Bytes) -> Option<(Bytes, Bytes)> {
    let n = b.iter().position(|c| *c == 0)?;
    Some((b.slice(..n), b.slice(n + 1..)))
}

/// One statement of a request.
#[derive(Default)]
struct Item {
    digest: Option<Arc<Digest>>,
    fx: Vec<Fx>,
    bound: Option<Bound>,
    /// A query for the mirror, and whether its statement has a name.
    copy: Option<(Cmd, bool)>,
}

impl Session {
    async fn run(&mut self) -> Result<()> {
        if self.replication {
            self.pump(0, vec![]).await?;
        }
        loop {
            self.doing.now(if self.q.open { Doing::InTransaction } else { Doing::Idle });
            self.calm = true;
            let leaving = self.leaving || self.aged && !self.q.keeps();
            if leaving && !self.q.open && self.client.rbuf.is_empty() {
                let ending = &self.q.app.common.ending;
                ending.left(self.q.finishing);
                let why = match (ending.stopping(), self.leaving) {
                    (true, _) => "FunCache is stopping",
                    (_, true) => "the servers have changed (FunCache)",
                    _ => "it is older than connection_max_age (FunCache)",
                };
                self.client.send(&fatal(GONE, &format!("terminating connection: {why}"))).await?;
                return Ok(());
            }
            let n = loop {
                match next(&self.client.rbuf) {
                    Next::One(n) => break n,
                    Next::Prepare(n) => {
                        self.calm = false;
                        let f = self.client.rbuf.split_to(n).freeze();
                        self.prepare(f).await?;
                        continue;
                    }
                    Next::Quit => return Ok(self.back.send(&self.client.rbuf).await?),
                    Next::Pass => {
                        self.calm = false;
                        if !self.pump(0, vec![]).await? {
                            return Ok(());
                        }
                        self.calm = true;
                        self.doing.now(if self.q.open { Doing::InTransaction } else { Doing::Idle });
                        continue;
                    }
                    Next::More => {}
                }
                let idle = self.q.registered && !self.q.open && self.client.rbuf.is_empty();
                self.q.handle.idle_since.store(if idle { now_ms() } else { 0 }, Relaxed);
                self.q.handle.keeps.store(self.q.keeps(), Relaxed);
                tokio::select! {
                    biased;
                    n = self.client.fill() => if n? == 0 { return Ok(()) },
                    n = self.back.fill() => {
                        if n? == 0 {
                            let _ = self.client.send(&self.back.rbuf).await;
                            bail!("server closed the connection");
                        }
                        self.news().await?;
                    }
                    Some(msg) = self.jobs.recv() => match msg {
                        Msg::Aged => {
                            self.aged = true;
                            break 0;
                        }
                        Msg::Leave(at) => {
                            self.leaving = true;
                            self.q.asked(at);
                            break 0;
                        }
                        Msg::Refresh(job) => {
                            self.q.handle.idle_since.store(0, Relaxed);
                            if let Some(behind) = self.q.behind_ms().filter(|_| job.spec.ctx.id == self.q.ctx && idle) {
                                self.calm = false;
                                self.limit_time(self.q.app.db_timeout(&self.q.seat.0, Some(&job.spec.digest))).await?;
                                // A simple query makes the server forget the unnamed statement.
                                if let (Cmd::Query(_), Some(s)) = (&job.cmd, self.stmts.get_mut(&b""[..])) {
                                    s.sent = false;
                                }
                                let max = self.q.app.cfg.cache.max_result.0 as usize;
                                let mut x = rerun(&mut self.back, &job.cmd, max).await?;
                                x.behind_ms = behind;
                                let _ = job.reply.send(x);
                                self.calm = true;
                            }
                        }
                    }
                }
            };
            if n == 0 {
                continue;
            }
            self.q.handle.idle_since.store(0, Relaxed);
            self.calm = false;
            self.doing.now(Doing::Active);
            let start = self.q.app.cfg.stats.timing.then(Instant::now);
            // Before a key is computed: rules decide who shares results, which is part of the key.
            if self.q.app.policy.load().generation != self.q.generation {
                self.rekey();
            }
            let f = self.client.rbuf.split_to(n).freeze();
            let go = if f[0] == b'Q' { self.simple(f).await } else { self.batch(f).await };
            if !go? {
                return Ok(());
            }
            if let (Some(source), Some(start)) = (self.q.source.take(), start) {
                self.q.app.reg.t().times.of(source).record(start.elapsed().as_micros() as u64);
            }
        }
    }

    /// Notices, notifications and changed parameters can come at any time.
    async fn news(&mut self) -> Result<()> {
        let mut n = 0;
        while let Some(h) = self.back.rbuf.get(n + 1..n + 5) {
            let end = n + 1 + u32::from_be_bytes(h.try_into().unwrap()) as usize;
            if self.back.rbuf.len() < end {
                break;
            }
            n = end;
        }
        let b = self.back.rbuf.split_to(n).freeze();
        let told: Vec<_> = messages(&b).filter(|m| m.0 == b'S').filter_map(|m| parameter(m.1)).collect();
        if self.report(told) {
            self.rekey();
        }
        Ok(self.client.send(&b).await?)
    }

    /// Returns whether something changed that matters.
    fn report(&mut self, told: Vec<(String, String)>) -> bool {
        let of_interest = [
            "client_encoding",
            "DateStyle",
            "IntervalStyle",
            "TimeZone",
            "standard_conforming_strings",
            "search_path",
            "integer_datetimes",
        ];
        let mut changed = false;
        for (k, v) in told.into_iter().filter(|p| of_interest.contains(&p.0.as_str())) {
            changed |= self.reported.insert(k, v.clone()) != Some(v);
        }
        changed
    }

    fn conforming(&self) -> bool {
        self.reported.get("standard_conforming_strings").is_none_or(|v| v == "on")
    }

    /// The schemas that names are searched in, if known.
    fn path(&self) -> Option<Arc<[String]>> {
        // Since version 18, the server reports it. "$user" is the current role.
        let other = |n: &str| ["role", "session_authorization"].contains(&n);
        let role = |s: &Setting| s.chained || other(&s.name);
        let first = self.initial.as_ref().is_none_or(|i| i.iter().any(|s| other(&s.0)));
        match self.reported.get("search_path") {
            Some(p) if !first && !self.log.iter().any(role) => {
                let mut m = self.parsed.lock();
                if m.path.is_none() || m.text != *p || m.user != self.q.user {
                    let path = Some(path(p, &self.q.user));
                    *m = Parsed { text: p.to_string(), user: self.q.user.clone(), path };
                }
                m.path.clone()
            }
            _ => self.asked.clone(),
        }
    }

    fn hint(&self) -> Option<Directive> {
        if let Some(s) = self.log.iter().rfind(|s| s.name == HINT) {
            let sc = sql::scan(s.sql.as_bytes(), false);
            return session_value(s.sql.as_bytes(), sc.toks.last_chunk::<1>()?);
        }
        session_directive(&self.initial.iter().flatten().rfind(|s| s.0 == HINT)?.1)
    }

    /// Recompute everything derived from the settings and the rules.
    fn rekey(&mut self) {
        // Sorted, so that sessions that made the same settings in a different order share results. Those that depend on
        // earlier ones keep their order.
        if !self.log.iter().any(|s| s.chained) {
            self.log.sort_by(|a, b| (&a.name, a.local).cmp(&(&b.name, b.local)));
        }
        self.about = None;
        let path = self.path();
        let user = self.q.user.clone();
        let nothing = self.no_schema.then(|| user.to_lowercase());
        self.q.rekey(&user, self.reads, |put| {
            put(b"postgresql");
            for (k, v) in &self.reported {
                put(k.as_bytes());
                put(v.as_bytes());
            }
            match &self.initial {
                Some(i) => i.iter().filter(|s| s.0 != HINT).for_each(|(k, v)| {
                    put(k.as_bytes());
                    put(v.as_bytes());
                }),
                None => put(&self.raw),
            }
            put(b"set");
            self.log.iter().filter(|s| s.name != HINT).for_each(|s| put(s.sql.as_bytes()));
            if let Some(p) = &path {
                put(b"path");
                p.iter().filter(|s| Some(*s) != nothing.as_ref()).for_each(|s| put(s.as_bytes()));
            }
        });
        self.name();
        self.q.set_hint(self.hint());
    }
    fn name(&mut self) {
        let functions = self.q.app.functions.clone();
        self.epoch = functions.epoch.load(Relaxed);
        self.q.set_names(Names { path: self.path(), functions, unknown: VOLATILE | READS });
    }

    /// Ask the server for what has to be known about a statement, once.
    async fn learn(&mut self, d: &Digest, directive: Option<Directive>) -> Result<()> {
        let app = self.q.app.clone();
        let known = |n: &String, db: &str| app.functions.get(db, n).is_some();
        let new = d.shape.functions.iter().chain(&self.unsure).any(|n| !known(n, &self.q.db));
        // Not in a transaction of the client: an error would end it.
        if self.state == b'I' && new && self.conforming() {
            let all = d.shape.functions.iter().chain(&self.unsure).filter(|n| !known(n, &self.q.db));
            let names: Vec<String> = all.cloned().collect::<BTreeSet<_>>().into_iter().collect();
            let moment = app.functions.moment();
            match ask(&mut self.back, &Functions::question(&names)).await? {
                Ok(rows) => app.functions.learn(&self.q.db, &names, &rows, moment),
                Err(e) => {
                    tracing::debug!("asking about functions: {e}");
                    names.iter().for_each(|n| app.functions.put(&self.q.db, n, VOLATILE | READS | ANYTHING));
                }
            }
        }
        if self.state == b'I' && !self.unsure.is_empty() {
            let flags = std::mem::take(&mut self.unsure).iter().fold(0, |f, n| f | self.flags_of(n));
            self.q.opaque |= flags & ANYTHING != 0;
        }
        if app.functions.epoch.load(Relaxed) != self.epoch {
            self.name();
        }
        let needs = Names::needs_path(d);
        let r = &self.q.policy.rules;
        let ruled = directive.or(self.q.hint()).is_some()
            || !(r.users.is_empty() && r.tables.is_empty() && r.queries.is_empty());
        // Results end when their tables are written to, so these have to be known, whatever the rules say.
        let known = self.q.app.changes.writes();
        let reads = ruled && d.shape.block.is_none() && self.may_cache();
        let writes = known && d.shape.kind != Kind::Select && self.state != b'E';
        // The same tables have to be found there.
        let mirrored = self.state != b'E' && d.shape.kind == Kind::Select && self.mirrors();
        if needs && self.path().is_none() && (reads || writes || mirrored) {
            let q = "select pg_catalog.current_setting('search_path'), current_user";
            if let Ok(r) = ask(&mut self.back, q).await? {
                let v = |i: usize| r.first().and_then(|r| r[i].clone()).unwrap_or_default();
                self.asked = Some(path(&v(0), &v(1)));
                self.rekey();
            }
        }
        if needs && ruled && self.q.policy.group(&self.q.user).is_some() && self.may_cache() {
            let user = self.q.user.to_lowercase();
            let there = match app.functions.own_schema(&self.q.db, &user) {
                Some(x) => x,
                None => {
                    let name = user.replace('\'', "''");
                    let q = format!("select 1 from pg_catalog.pg_namespace where pg_catalog.lower(nspname) = '{name}'");
                    let x = ask(&mut self.back, &q).await?.map_or(true, |r| !r.is_empty());
                    app.functions.put_schema(&self.q.db, &user, x);
                    x
                }
            };
            if std::mem::replace(&mut self.no_schema, !there) == there {
                self.rekey();
            }
        }
        // For the rules, if it matters which table is meant; and to know what else the session's own writes change.
        let writes = d.shape.kind != Kind::Select && (ruled || self.q.registered || known);
        if self.state != b'E' && self.conforming() && (writes || ruled && (self.q.has_written() || !self.q.planned(d)))
        {
            let names = Names { path: self.path(), functions: app.functions.clone(), unknown: 0 };
            let differ = |t: &String| names.table(&self.q.db, t).is_some_and(|v| self.q.policy.differ(&v));
            let new = |t: &&String| {
                (writes || known || self.q.has_written() || !t.contains('.') && differ(t))
                    && app.functions.tables(&self.q.db, last_part(t)).is_none()
            };
            let new: BTreeSet<String> = d.shape.tables.iter().filter(new).map(|t| last_part(t).to_string()).collect();
            if !new.is_empty() {
                let new: Vec<String> = new.into_iter().collect();
                let moment = app.functions.moment();
                if let Ok(rows) = ask(&mut self.back, &Functions::question_tables(&new)).await? {
                    app.functions.learn_tables(&self.q.db, &new, &rows, moment);
                }
                self.name();
            }
        }
        self.unfit = needs && self.path().is_none() || !self.unsure.is_empty() || !self.conforming();
        Ok(())
    }
    fn flags_of(&self, function: &str) -> u8 {
        self.q.app.functions.get(&self.q.db, function).unwrap_or(ANYTHING)
    }
    /// As far as the transaction is concerned.
    fn may_cache(&self) -> bool {
        let u = self.q.policy.rules.users.get(&self.q.user).and_then(|u| u.in_transaction);
        self.state == b'I'
            || self.state == b'T' && u.unwrap_or(self.q.app.cfg.cache.in_transaction) != InTransaction::Never
    }

    /// Everything that a statement with this pattern does, apart from what its text says.
    fn called(&mut self, d: &Digest, fx: &mut Vec<Fx>) {
        for n in &d.shape.functions {
            match self.q.app.functions.get(&self.q.db, n) {
                Some(f) if f & ANYTHING != 0 => {
                    fx.extend([Fx::Write(None), Fx::Anything]);
                    return;
                }
                Some(_) => {}
                None => {
                    self.unsure.insert(n.clone());
                    fx.push(Fx::Write(None));
                }
            }
        }
    }
    /// Is it cached although it calls functions that could do anything? Only if somebody has said so for this query.
    fn meant(&self, d: &Digest, directive: Option<Directive>) -> bool {
        let flags = |n: &String| self.q.app.functions.get(&self.q.db, n);
        // What is not known yet has to be remembered: see `called`.
        if d.shape.functions.iter().any(|n| flags(n).is_none()) {
            return false;
        }
        d.shape.functions.iter().all(|n| flags(n).unwrap_or(0) & ANYTHING == 0)
            || directive.is_some_and(|d| d.ttl_ms.is_some_and(|t| t > 0))
            || self.q.policy.query(d).is_some_and(|q| q.ttl.is_some())
    }

    fn scan(&self, q: &[u8]) -> (Scan, Arc<Digest>) {
        let sc = sql::scan(q, !self.conforming());
        let d = self.q.app.reg.digest_by(q, &sc, sql::shape);
        (sc, d)
    }

    async fn simple(&mut self, f: Bytes) -> Result<bool> {
        let q = f.slice(5..f.len().max(6) - 1);
        let (sc, d) = self.scan(&q);
        (self.prepares, self.named) = (None, false);
        // Also if the answer comes from the cache.
        self.leftover |= self.stmts.remove(&b""[..]).is_some_and(|s| s.sent);
        self.learn(&d, sc.directive).await?;
        if d.shape.kind == Kind::Select && d.shape.block.is_none() && self.meant(&d, sc.directive) {
            let mut h = self.q.keyer.clone();
            h.update(b"Q");
            sc.canon(&mut h, &q);
            query::select(self, &f, first16(h), &d, sc.directive, Cmd::Query(q)).await?;
            return Ok(true);
        }
        let begins = sql::begins(&q, &sc);
        let item = |(fx, bound)| Item { fx, bound, ..Default::default() };
        let mut items: Vec<Item> = sql::effects(&q, &sc).into_iter().zip(sql::bounds(&q, &sc)).map(item).collect();
        if let [i] = &mut items[..] {
            i.copy = self.copy(&d, || (Cmd::Query(q.clone()), false));
        }
        if let Some(i) = items.last_mut() {
            self.called(&d, &mut i.fx);
            i.digest = Some(d);
        }
        self.general(f, items, vec![], begins).await
    }

    /// A statement from the content of Parse.
    fn statement(&self, m: &Bytes) -> Option<(Bytes, Stmt)> {
        let (name, rest) = cstr(m)?;
        let (q, types) = cstr(&rest)?;
        let (sc, digest) = self.scan(&q);
        let mut h = blake3::Hasher::new();
        sc.canon(&mut h, &q);
        let s = Stmt {
            parse: build(b'P', m),
            sql: exact(&q),
            types: exact(&types),
            fx: sql::effects(&q, &sc).concat(),
            bound: sql::bounds(&q, &sc).pop().flatten(),
            digest,
            directive: sc.directive,
            canon: *h.finalize().as_bytes(),
            sent: false,
        };
        Some((exact(&name), s))
    }

    /// See `exchange::prepare`.
    async fn prepare(&mut self, f: Bytes) -> Result<()> {
        // Without the Flush. The Describe may be about something else, that the server does not have yet.
        let f = f.slice(..f.len() - 5);
        self.resend_all().await?;
        let new = messages(&f).next().and_then(|m| self.statement(&f.slice_ref(m.1)));
        let (error, seen) = exchange::prepare(&mut self.back, &mut self.client, &f).await?;
        if let Some((n, s)) = new {
            if seen.parsed > 0 {
                self.stmts.insert(n, Stmt { sent: true, ..s });
            } else if n.is_empty() {
                self.stmts.remove(&n);
            }
        }
        self.after(seen);
        // After an error, everything up to the next Sync is ignored.
        while error.is_some() {
            let b = &mut self.client.rbuf;
            if let Some(h) = b.get(..5) {
                let (sync, n) = (h[0] == b'S', u32::from_be_bytes(h[1..].try_into()?) as usize + 1);
                if b.len() >= n {
                    b.advance(n);
                    if sync {
                        let z = self.ready();
                        self.client.send(&z).await?;
                        break;
                    }
                    continue;
                }
            }
            if self.client.fill().await? == 0 {
                bail!("client connection lost");
            }
        }
        Ok(())
    }

    /// Everything up to a Sync.
    async fn batch(&mut self, f: Bytes) -> Result<bool> {
        let mut new: Vec<(Bytes, Stmt)> = vec![];
        // Which statement, by its name, and by its place in `new`: the next one can take the name. Then the parameters.
        let mut portals: HashMap<Bytes, (Bytes, Option<usize>, Bytes)> = HashMap::new();
        // Those that are executed.
        let mut runs: Vec<(Bytes, Option<usize>, Bytes)> = vec![];
        // The shape of the only query in it.
        let mut shape = vec![];
        let (mut one, mut max_rows, mut used, mut closed) = (true, [0; 4], vec![], vec![]);
        let mut at = 0;
        while let Some(h) = f.get(at + 1..at + 5) {
            let end = at + 1 + u32::from_be_bytes(h.try_into().unwrap()) as usize;
            let (kind, m) = (f[at], f.slice(at + 5..end));
            at = end;
            let head = |m: &Bytes| m.first().copied().unwrap_or(0);
            match kind {
                b'P' => {
                    one &= new.is_empty() && shape.is_empty();
                    match self.statement(&m) {
                        Some(s) => new.push(s),
                        None => one = false,
                    }
                }
                b'B' => {
                    one &= head(&m) == 0 && !shape.contains(&b'B');
                    if let Some((portal, (stmt, tail))) = cstr(&m).and_then(|(p, r)| Some((p, cstr(&r)?))) {
                        used.push(stmt.clone());
                        let i = new.iter().rposition(|x| x.0 == stmt);
                        portals.insert(portal, (stmt, i, tail));
                    }
                    shape.push(b'B');
                }
                b'D' if head(&m) == b'S' => {
                    let n = cstr(&m.slice(1..)).map(|x| x.0).unwrap_or_default();
                    used.push(n);
                    shape.push(b'd');
                }
                b'D' => {
                    one &= m[..] == b"P\0"[..] && shape.contains(&b'B');
                    shape.push(b'D');
                }
                b'E' => {
                    one &= head(&m) == 0 && shape.contains(&b'B') && runs.is_empty();
                    if let Some((portal, rest)) = cstr(&m) {
                        max_rows = rest[..].try_into().unwrap_or([0; 4]);
                        // Otherwise it goes on reading an open portal.
                        runs.extend(portals.get(&portal).cloned());
                    }
                    shape.push(b'E');
                }
                b'C' if m[..] == b"P\0"[..] && !runs.is_empty() => shape.push(b'C'),
                b'C' => {
                    one = false;
                    if let Some((n, _)) = cstr(&m.slice(m.len().min(1)..)).filter(|_| head(&m) == b'S') {
                        used.push(n.clone());
                        closed.push(n);
                    }
                }
                _ => {}
            }
        }
        // All of the messages have to be about the same statement.
        let name = runs.first().map(|r| r.0.clone()).unwrap_or_default();
        one &= runs.len() == 1 && used.iter().all(|n| *n == name) && new.first().is_none_or(|n| n.0 == name);
        // The server has to say that a name is taken.
        one &= new.is_empty() || name.is_empty() || !self.stmts.contains_key(&name);
        // In a transaction, a portal that was not read to the end stays open.
        one &= max_rows == [0; 4] || self.state == b'I';
        self.prepares = new.first().map(|n| n.0.clone());
        self.named = !name.is_empty();

        // Whatever is executed has to be understood.
        let find = |n: &Bytes, i: Option<usize>| i.map_or_else(|| self.stmts.get(n), |i| Some(&new[i].1));
        let all: Vec<_> =
            runs.iter().filter_map(|r| find(&r.0, r.1).map(|s| (s.digest.clone(), s.directive))).collect();
        for (d, dir) in &all {
            self.learn(d, *dir).await?;
        }
        let ready =
            |s: &Session, d: &Digest, dir| d.shape.kind == Kind::Select && d.shape.block.is_none() && s.meant(d, dir);
        if let (true, [(d, dir)]) = (one, &all[..]) {
            if ready(self, d, *dir) {
                if let Some((n, s)) = new.pop() {
                    self.stmts.insert(n, s);
                }
                let st = self.stmts.get(&name).context("no statement")?;
                let run = Run { types: st.types.clone(), shape, bind: runs[0].2.clone(), max_rows };
                let exec = run.encode();
                let mut h = self.q.keyer.clone();
                h.update(b"X");
                h.update(&st.canon);
                h.update(&exec);
                let sql = st.sql.clone();
                if self.prepares.is_none() {
                    self.resend(&[name]).await?;
                }
                query::select(self, &f, first16(h), d, *dir, Cmd::Stmt { sql, exec }).await?;
                return Ok(true);
            }
        }
        let mut items = vec![];
        for (n, i, tail) in &runs {
            let s = i.map_or_else(|| self.stmts.get(n), |i| Some(&new[i].1));
            let Some(s) = s else {
                items.push(Item::default());
                continue;
            };
            let (d, mut fx, bound) = (s.digest.clone(), s.fx.clone(), s.bound);
            let copy = self.copy(&d, || {
                // All rows, also if the client reads them in parts.
                let run = Run { types: s.types.clone(), shape: b"BDE".to_vec(), bind: tail.clone(), max_rows: [0; 4] };
                (Cmd::Stmt { sql: s.sql.clone(), exec: run.encode() }, !n.is_empty())
            });
            with_parameters(&mut fx, tail);
            self.called(&d, &mut fx);
            items.push(Item { digest: Some(d), fx, bound, copy });
        }
        used.retain(|n| !new.iter().any(|x| x.0 == *n));
        self.resend(&used).await?;
        let go = self.general(f, items, new, false).await?;
        closed.iter().for_each(|n| drop(self.stmts.remove(n)));
        Ok(go)
    }

    /// Prepare statements on the server that so far exist only here.
    async fn resend(&mut self, names: &[Bytes]) -> Result<()> {
        if self.leftover && names.iter().any(|n| n.is_empty()) && !self.stmts.contains_key(&b""[..]) {
            let b = [build(b'C', b"S\0"), build(b'S', b"")].concat();
            exchange(&mut self.back, None, &b, Want::default()).await?;
            self.leftover = false;
        }
        for n in names {
            let Some(s) = self.stmts.get_mut(n).filter(|s| !s.sent) else { continue };
            let mut b = BytesMut::from(&s.parse[..]);
            b.put_slice(&build(b'S', b""));
            let (x, _) = exchange(&mut self.back, None, &b, Want::default()).await?;
            s.sent = x.error.is_none();
        }
        Ok(())
    }
    async fn resend_all(&mut self) -> Result<()> {
        let mut names: Vec<_> = self.stmts.iter().filter(|s| !s.1.sent).map(|s| s.0.clone()).collect();
        names.extend(self.leftover.then(Bytes::new));
        self.resend(&names).await
    }

    /// Anything that is not cached because of what it is. false = the session has ended.
    async fn general(&mut self, f: Bytes, mut items: Vec<Item>, new: Vec<(Bytes, Stmt)>, begins: bool) -> Result<bool> {
        let last = items.iter().rev().find_map(|i| i.digest.clone());
        let bad = items.iter().filter_map(|i| i.digest.as_ref()).find(|d| self.q.policy.blocked(d)).cloned();
        if let Some(d) = bad {
            query::blocked(self, &f, &d).await?;
            return Ok(true);
        }
        for d in items.iter().filter_map(|i| i.digest.as_ref()) {
            let why = d.shape.block.map_or(No::Nondeterministic, No::Block);
            self.q.count(d, Err(why));
        }
        let all = || items.iter().flat_map(|i| &i.fx);
        if all().any(|x| matches!(x, Fx::Prepared(_))) {
            self.resend_all().await?;
        }
        let runs = |d: &Arc<Digest>| d.shape.kind == Kind::Select;
        let wait = begins
            || last.as_ref().is_some_and(runs)
            || all().any(|x| matches!(x, Fx::Write(_) | Fx::Temp(_) | Fx::Anything));
        if wait {
            if let Some(d) = &last {
                self.q.wait_for_units(d).await;
            }
            if !enter_database(self, &f, last.as_deref(), Instant::now()).await? {
                return Ok(true);
            }
        }
        if f[0] == b'Q' {
            self.stmts.remove(&b""[..]);
        }
        let before = self.state;
        let all = || items.iter().flat_map(|i| &i.fx);
        let plain = all().next().is_some() && all().all(|x| matches!(x, Fx::Write(_)));
        let tables = all().flat_map(|x| self.tables_of(x)).collect();
        let end = self.q.writes(tables, plain);
        let finished = end.as_ref().map(|f| f as &(dyn Fn() + Send + Sync));
        let want = Want { finished, ..Default::default() };
        let (x, seen) = exchange(&mut self.back, Some(&mut self.client), &f, want).await?;
        for (i, (n, s)) in new.into_iter().enumerate() {
            if i < seen.parsed {
                self.stmts.insert(n, Stmt { sent: true, ..s });
            } else if n.is_empty() {
                self.stmts.remove(&n);
            }
        }
        if let Some(d) = &last {
            let fault = self.fault(&x);
            self.q.ran(d, &x, fault);
            // Temporary tables say nothing about those of others.
            let temp = items.last().is_some_and(|i| i.fx.iter().any(|x| matches!(x, Fx::Temp(_))));
            if !temp && ["create ", "alter ", "drop "].iter().any(|p| d.text.starts_with(p)) {
                self.q.app.functions.forget_tables();
            }
        } else {
            self.q.charge(Work::Pass, x.bytes);
        }
        if self.mirrors() {
            self.mirror(&mut items[..], seen.completed);
        }
        let fx: Vec<_> = items.into_iter().map(|i| i.fx).collect();
        if seen.copy {
            return self.pump(1, fx).await;
        }
        let done = seen.completed;
        self.after(seen);
        self.apply(fx, Some(done), x.error.is_some(), before);
        self.q.written();
        Ok(true)
    }

    fn mirrors(&self) -> bool {
        self.q.app.mirror.load().as_ref().is_some_and(|m| m.on())
    }
    /// What the mirror needs to run this, if it is a query.
    fn copy(&self, d: &Digest, cmd: impl FnOnce() -> (Cmd, bool)) -> Option<(Cmd, bool)> {
        (self.mirrors() && d.shape.kind == Kind::Select && d.shape.block != Some(Block::MultiStatement)).then(cmd)
    }
    /// These statements have run, the first `done` of them without an error. Before `after`, which ends the transaction.
    fn mirror(&mut self, items: &mut [Item], done: usize) {
        for i in items.iter_mut().take(done) {
            if let (Some((cmd, named)), Some(d)) = (i.copy.take(), &i.digest) {
                self.named = named;
                query::mirror(self, true, d, &cmd, true);
            }
            let Some(b) = i.bound else { continue };
            // The text of several statements is not that of this one.
            let own = i.digest.clone().filter(|d| d.shape.block != Some(Block::MultiStatement));
            let (rollback, chain) = match b {
                Bound::Begin(l) => {
                    // Inside of a transaction, it does nothing.
                    if self.q.mirrored.is_none() {
                        self.q.levels[0] = l;
                        let ctx = self.about();
                        self.q.mirrored = self.q.start_there(ctx, own, false);
                    }
                    continue;
                }
                Bound::Level(l) => {
                    self.q.mirrored.iter_mut().for_each(|t| t.set_level(l));
                    continue;
                }
                Bound::Session(l) => {
                    self.q.levels[1] = l;
                    continue;
                }
                Bound::Commit { chain } => (false, chain),
                Bound::Rollback { chain } => (true, chain),
            };
            let Some(mut t) = self.q.mirrored.take() else { continue };
            t.end = own.map(|d| (d, rollback));
            self.q.levels[0] = t.level.filter(|_| chain);
            drop(t);
            if chain {
                let ctx = self.about();
                self.q.mirrored = self.q.start_there(ctx, None, false);
            }
        }
    }

    /// Follow the session after a response.
    fn after(&mut self, seen: Seen) {
        self.state = seen.state;
        self.q.transaction(seen.state != b'I', true);
        self.q.locked = seen.state == b'E';
        if self.report(seen.parameters) {
            self.rekey();
        }
    }

    /// Pass everything on in both directions until nothing is open any more. `waiting`: responses that the server still
    /// owes, to requests that did `first`. false = the connection has ended.
    async fn pump(&mut self, waiting: u64, first: Vec<Vec<Fx>>) -> Result<bool> {
        if waiting == 0 {
            self.resend_all().await?;
        }
        let before = self.state;
        let mut p = Pump::new(&mut self.client, &mut self.back, self.state, waiting);
        let (mut counted, mut looked, mut written) = (0, 0, self.q.unfinished());
        if self.q.app.changes.writes() && !self.replication {
            p.hold();
        }
        loop {
            if let Some(sent) = p.finished() {
                // As in `Core::writes`.
                written.extend(self.written_by(&sent[looked..]));
                looked = sent.len();
                written.iter().for_each(|t| self.q.app.changes.stamp(t.as_deref()));
            }
            let s = &p.state;
            self.doing.now(match s.transaction {
                _ if s.waiting > 0 => Doing::Active,
                b'I' => Doing::Idle,
                _ => Doing::InTransaction,
            });
            let n = s.queries - std::mem::replace(&mut counted, s.queries);
            if n > 0 {
                let t = self.q.app.reg.t();
                [&t.queries, &t.bypass, &self.q.seat.0.u().queries].into_iter().for_each(|c| add(c, n));
            }
            if p.done() && !self.replication {
                break;
            }
            let r = p.run(&mut self.client, &mut self.back).await;
            if !matches!(r, Ok(ref e) if !matches!(e, Event::End)) {
                // Some of it may have been done all the same.
                let sent = p.got().0;
                drop(p);
                let fx = self.noted(sent);
                let tables: Vec<_> = fx.iter().flatten().flat_map(|x| self.tables_of(x)).collect();
                tables.into_iter().for_each(|t| self.q.wrote(t));
                return Ok(r.map(|_| false)?);
            }
        }
        let (sent, told) = p.got();
        let (state, failed) = (p.state.transaction, p.state.errors > 0);
        drop(p);
        let parameters = told.iter().filter_map(|g| parameter(&g.text)).collect();
        let mut fx = first;
        fx.extend(self.noted(sent));
        if fx.iter().flatten().any(|x| matches!(x, Fx::Commit | Fx::Rollback)) {
            // If another one is open now, it starts there with its next query.
            self.q.mirrored = None;
        }
        self.after(Seen { state, parameters, ..Default::default() });
        self.apply(fx, None, failed, before);
        self.q.written();
        Ok(true)
    }

    /// Tables that these requests may write to; None = any.
    fn written_by(&self, sent: &[Grabbed]) -> BTreeSet<Option<String>> {
        let mut out = BTreeSet::new();
        let mut of = |fx: &[Fx], d: &Digest| {
            fx.iter().for_each(|x| out.extend(self.tables_of(x)));
            let harmless = |n: &String| self.q.app.functions.get(&self.q.db, n).is_some_and(|f| f & ANYTHING == 0);
            if !d.shape.functions.iter().all(harmless) {
                out.insert(None);
            }
        };
        let mut cut = false;
        for g in sent {
            cut |= g.cut && matches!(g.kind, b'Q' | b'P');
            match g.kind {
                b'Q' => {
                    let q = g.text.slice(..g.text.len().saturating_sub(!g.cut as usize));
                    let (sc, d) = self.scan(&q);
                    of(&sql::effects(&q, &sc).concat(), &d);
                }
                b'P' => self.statement(&g.text).iter().for_each(|(_, s)| of(&s.fx, &s.digest)),
                b'B' => {
                    let known = cstr(&g.text).and_then(|(_, r)| self.stmts.get(&cstr(&r)?.0));
                    known.iter().for_each(|s| of(&s.fx, &s.digest));
                }
                _ => {}
            }
        }
        if cut {
            out.insert(None);
        }
        out
    }

    fn passed(&self, d: &Digest) {
        if let Some(m) = self.q.app.mirror.load().as_ref().filter(|m| m.on() && d.shape.kind == Kind::Select) {
            m.skip(Skip::Pipeline);
        }
    }
    /// Requests that have passed: remember the statements, and return what they did.
    fn noted(&mut self, sent: Vec<Grabbed>) -> Vec<Vec<Fx>> {
        let mut portals: HashMap<Bytes, (Bytes, Bytes)> = HashMap::new();
        let mut out = vec![];
        for g in sent {
            match g.kind {
                b'Q' => {
                    self.stmts.remove(&b""[..]);
                    let q = g.text.slice(..g.text.len().saturating_sub(!g.cut as usize));
                    let (sc, d) = self.scan(&q);
                    let mut fx = sql::effects(&q, &sc);
                    self.passed(&d);
                    let mut more = vec![];
                    self.called(&d, &mut more);
                    if g.cut {
                        // Of a very long one we have only the start. Usually it is an INSERT with a lot of data.
                        more.push(Fx::Write(None));
                        if !matches!(fx.first().and_then(|f| f.first()), Some(Fx::Write(_))) {
                            more.push(Fx::Anything);
                        }
                    }
                    fx.push(more);
                    out.extend(fx);
                }
                b'P' => {
                    if let Some((n, s)) = self.statement(&g.text).filter(|_| !g.cut) {
                        self.stmts.insert(n, Stmt { sent: true, ..s });
                    } else if let Some((n, _)) = cstr(&g.text) {
                        self.stmts.remove(&n);
                    }
                }
                b'B' => {
                    if let Some((portal, (stmt, tail))) = cstr(&g.text).and_then(|(p, r)| Some((p, cstr(&r)?))) {
                        portals.insert(portal, (stmt, tail));
                    }
                }
                b'E' => {
                    let Some((portal, _)) = cstr(&g.text) else { continue };
                    let Some((stmt, tail)) = portals.get(&portal) else { continue };
                    let Some(s) = self.stmts.get(stmt) else {
                        out.push(vec![Fx::Write(None), Fx::Anything]);
                        continue;
                    };
                    let (d, mut fx) = (s.digest.clone(), s.fx.clone());
                    with_parameters(&mut fx, tail);
                    self.passed(&d);
                    self.called(&d, &mut fx);
                    out.push(fx);
                }
                b'C' if g.text.starts_with(b"S") => {
                    if let Some((n, _)) = cstr(&g.text.slice(1..)) {
                        self.stmts.remove(&n);
                    }
                }
                _ => {}
            }
        }
        out
    }

    /// Take note of what statements did to the session. `done`: how many of them ran without an error; None = that is
    /// known only if nothing failed. `before`: the state of the transaction before them.
    fn apply(&mut self, items: Vec<Vec<Fx>>, done: Option<usize>, failed: bool, mut before: u8) {
        let mut changed = false;
        // Without BEGIN, an error undoes everything in the request.
        let undone = failed && self.state == b'I' && !items.iter().flatten().any(|x| *x == Fx::Begin) && before == b'I';
        for (i, fx) in items.into_iter().enumerate() {
            for x in fx {
                if let Fx::Write(_) = x {
                    // Also after errors: part of the work may have been done.
                    self.tables_of(&x).into_iter().for_each(|t| self.q.wrote(t));
                    continue;
                }
                if done.is_some_and(|d| i >= d) {
                    continue;
                }
                if done.is_none() && failed {
                    // Unknown which of them ran.
                    self.q.opaque |= !matches!(x, Fx::Begin | Fx::Commit | Fx::Rollback | Fx::Prepared(_));
                    continue;
                }
                match x {
                    Fx::Begin if self.saved.is_none() => self.save(),
                    Fx::Commit if before != b'E' => changed |= self.commit(),
                    Fx::Commit | Fx::Rollback => {
                        changed |= self.rollback();
                        before = b'I';
                    }
                    Fx::Undo => {
                        self.q.opaque |= self.saved.as_ref().is_none_or(|s| s.log != self.log);
                        self.limit.now = None;
                    }
                    Fx::Set { .. } | Fx::Reset(_) | Fx::ResetAll if undone => {}
                    Fx::Set { var, .. } if var.name == "statement_timeout" => self.limit = Limit::default(),
                    Fx::Set { var, local } => {
                        if !var.chained {
                            let also = if var.name == "session_authorization" { "role" } else { "" };
                            self.log.retain(|o| o.name != var.name && o.name != also || local && !o.local);
                        }
                        self.keep(var.name, var.sql, var.chained, local);
                        changed = true;
                    }
                    Fx::Reset(n) if n == "statement_timeout" => self.limit = Limit::default(),
                    Fx::Reset(n) => {
                        self.log.retain(|o| o.name != n && (n != "session_authorization" || o.name != "role"));
                        if self.log.iter().any(|o| o.chained) {
                            self.keep(n.clone(), format!("RESET {n}"), true, false);
                        }
                        changed = true;
                    }
                    Fx::ResetAll => {
                        self.limit = Limit::default();
                        // These two stay.
                        let stays = |o: &Setting| ["role", "session_authorization"].contains(&o.name.as_str());
                        self.log.retain(|o| stays(o) || o.chained);
                        if self.log.iter().any(|o| o.chained) {
                            self.keep("all".into(), "RESET ALL".into(), true, false);
                        }
                        changed = true;
                    }
                    Fx::DiscardAll => {
                        self.log.clear();
                        self.stmts.clear();
                        self.unsure.clear();
                        (self.saved, self.limit) = (None, Limit::default());
                        self.q.clear();
                        changed = true;
                    }
                    Fx::DropTemp => self.q.temp.clear(),
                    Fx::Temp(t) => drop(self.q.temp.insert(t)),
                    Fx::Anything => self.q.opaque = true,
                    Fx::Prepared(Some(n)) if n.is_empty() => self.stmts.clear(),
                    Fx::Prepared(Some(n)) => {
                        // Names of statements are compared as they were written, but words come in lower case.
                        self.stmts.retain(|k, _| !k.eq_ignore_ascii_case(n.as_bytes()));
                    }
                    Fx::Begin | Fx::Prepared(None) | Fx::Write(_) => {}
                }
            }
        }
        if self.state == b'I' {
            changed |= self.commit();
        } else if self.saved.is_none() {
            self.save();
        }
        if changed {
            self.asked = None;
            self.rekey();
        }
    }
    /// Which tables this writes to; None = any.
    fn tables_of(&self, x: &Fx) -> Vec<Option<String>> {
        let Fx::Write(t) = x else { return vec![] };
        let names = Names { path: self.path(), functions: self.q.app.functions.clone(), unknown: 0 };
        let list = |ts: &Vec<String>| -> Option<Vec<String>> {
            let alone = |t: &String| self.q.app.functions.tables(&self.q.db, last_part(t)).is_some_and(|t| !t.spreads);
            if !ts.iter().all(alone) {
                return None;
            }
            Some(ts.iter().map(|t| names.table(&self.q.db, t)).collect::<Option<Vec<_>>>()?.concat())
        };
        t.as_ref().and_then(list).map_or(vec![None], |v| v.into_iter().map(Some).collect())
    }
    fn keep(&mut self, name: String, sql: String, chained: bool, local: bool) {
        if self.log.len() >= MAX_SETTINGS {
            self.q.opaque = true;
        } else {
            self.log.push(Setting { name, sql, chained, local });
        }
    }
    fn save(&mut self) {
        self.saved = Some(Saved { log: self.log.clone(), opaque: self.q.opaque, limit: self.limit });
    }
    fn commit(&mut self) -> bool {
        self.saved = None;
        let n = self.log.len();
        self.log.retain(|s| !s.local);
        self.log.len() != n
    }
    fn rollback(&mut self) -> bool {
        let Some(s) = self.saved.take() else { return self.commit() };
        (self.q.opaque, self.limit) = (s.opaque, s.limit);
        std::mem::replace(&mut self.log, s.log) != self.log
    }

    fn ready(&self) -> Bytes {
        build(b'Z', &[self.state])
    }
    /// An answer that did not come from the server just now, as this client expects it.
    async fn answer(&mut self, body: &[u8]) -> Result<()> {
        let head: &[u8] = if self.prepares.is_some() { b"1\0\0\0\x04" } else { b"" };
        let end = self.ready();
        if body.len() < 16 << 10 {
            self.client.send(&[head, body, &end].concat()).await?;
        } else {
            self.client.io.write_all(head).await?;
            self.client.io.write_all(body).await?;
            self.client.send(&end).await?;
        }
        Ok(())
    }
}

/// What set_config() does depends on the parameters, too.
fn with_parameters(fx: &mut [Fx], bind: &[u8]) {
    for x in fx {
        if let Fx::Set { var, .. } = x {
            if var.chained {
                var.sql += &format!(" -- {}", blake3::hash(bind).to_hex());
            }
        }
    }
}

impl Protocol for Session {
    fn q(&mut self) -> &mut Core {
        &mut self.q
    }
    fn fit(&self) -> bool {
        !self.unfit && !self.reported.get("client_encoding").is_some_and(|e| unsafe_encoding(e))
    }
    fn repeatable(&self) -> bool {
        !self.reported.get("client_encoding").is_some_and(|e| unsafe_encoding(e))
    }
    fn named(&self) -> bool {
        self.named
    }
    fn whole(_: &Bytes) -> bool {
        true
    }
    fn about(&mut self) -> Arc<Ctx> {
        let new = || {
            let quoted = |s: &String| format!("\"{}\"", s.replace('"', "\"\""));
            let all = |p: Arc<[String]>| p.iter().map(quoted).collect::<Vec<_>>().join(", ");
            let first = self.initial.iter().flatten().filter(|s| s.0 != HINT).map(|(k, v)| set(k, v));
            let log = self.log.iter().filter(|s| s.name != HINT).map(|s| s.sql.clone());
            // As the server says it is now. It says that before the client has set anything, too.
            let said = ["client_encoding", "DateStyle", "IntervalStyle", "TimeZone"];
            let said = said.iter().filter_map(|k| Some(set(k, self.reported.get(*k)?)));
            let strings = (!self.conforming()).then(|| set("standard_conforming_strings", "off"));
            let path = self.path().filter(|p| !p.is_empty()).map(|p| set("search_path", &all(p)));
            self.q.app.ctxs.get(Ctx {
                id: self.q.ctx,
                user: self.q.user.clone(),
                db: self.q.db.clone(),
                charset: 0,
                caps: 0,
                set_log: first.chain(log).chain(said).chain(strings).chain(path).collect(),
                replayable: self.initial.is_some() && !self.log.iter().any(|s| s.chained),
                stats: self.q.app.reg.stripes.clone(),
                tenant: self.q.seat.0.clone(),
            })
        };
        if self.about.is_none() {
            self.about = Some(new());
        }
        self.about.clone().unwrap()
    }
    fn fault(&self, x: &Exec) -> Option<Fault> {
        // The same code for a time limit and for a request to cancel.
        let ours = self.limit.now.filter(|n| *n > 0 && self.limit.own != Some(*n));
        x.error.map(|e| {
            let c = exchange::code(e);
            match c.as_str() {
                _ if e == number("57014") && ours.is_some_and(|n| x.us >= n * 900) => Fault::TimeLimit,
                "57014" | "40001" | "40P01" | "55P03" => Fault::Interrupted,
                c if ["57P", "53", "08", "58", "XX"].iter().any(|p| c.starts_with(p)) => Fault::Interrupted,
                _ => Fault::Other,
            }
        })
    }
    async fn limit_time(&mut self, RunLimit { ms, exact }: RunLimit) -> Result<()> {
        if self.state == b'E' || ms == 0 && !exact && self.limit.now == self.limit.own {
            return Ok(());
        }
        if self.limit.own.is_none() {
            let q = "select setting from pg_catalog.pg_settings where name = 'statement_timeout'";
            let r = ask(&mut self.back, q).await?.unwrap_or_default();
            let own = r.first().and_then(|r| r[0].as_ref()?.parse().ok()).unwrap_or(0);
            self.limit = Limit { own: Some(own), now: Some(own) };
        }
        let own = self.limit.own.unwrap_or(0);
        let want = if !exact && (ms == 0 || own > 0 && own < ms) { own } else { ms };
        if self.limit.now != Some(want) {
            if let Err(e) = ask(&mut self.back, &format!("set statement_timeout = {want}")).await? {
                tracing::debug!("setting statement_timeout: {e}");
            }
            self.limit.now = Some(want);
        }
        Ok(())
    }
    async fn client_input(&mut self) -> std::io::Result<usize> {
        self.client.fill().await
    }
    async fn run(&mut self, f: &Bytes, w: Want<'_>) -> Result<Exec> {
        if f[0] == b'Q' {
            self.stmts.remove(&b""[..]);
        }
        let before = self.state;
        let (x, seen) = exchange(&mut self.back, Some(&mut self.client), f, w).await?;
        if let Some(n) = &self.prepares {
            match self.stmts.get_mut(n) {
                Some(s) if seen.parsed > 0 => s.sent = true,
                _ => drop(self.stmts.remove(n)),
            }
        }
        self.after(seen);
        // A commit or rollback cannot be in it, but a transaction may have been open without our knowledge.
        self.apply(vec![], Some(0), x.error.is_some(), before);
        Ok(x)
    }
    async fn send(&mut self, b: &Bytes) -> Result<()> {
        self.answer(b).await
    }
    async fn send_entry(&mut self, e: &Entry) -> Result<()> {
        self.answer(&e.plain()).await
    }
    async fn refuse(&mut self, _: &Bytes, no: Refusal, why: &str) -> Result<()> {
        // With this server, an error ends the transaction, and clients rely on it: COMMIT must not keep the other half.
        if self.state == b'T' {
            let fail = build(b'Q', b"do $$begin raise exception 'refused by FunCache'; end$$\0");
            let (x, seen) = exchange(&mut self.back, None, &fail, Want::default()).await?;
            self.after(seen);
            self.apply(vec![], Some(0), x.error.is_some(), b'T');
            self.stmts.get_mut(&b""[..]).into_iter().for_each(|s| s.sent = false);
        }
        // insufficient_privilege, configuration_limit_exceeded
        let code = if let Refusal::Blocked = no { "42501" } else { "53400" };
        let b = [error(code, why), self.ready()].concat();
        Ok(self.client.send(&b).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn requests() {
        let m = |k: u8, t: &[u8]| build(k, t).to_vec();
        let all = [m(b'P', b"\0select 1\0\0\0"), m(b'B', b"\0\0\0\0\0\0\0\0"), m(b'E', b"\0\0\0\0\0"), m(b'S', b"")];
        let batch = all.concat();
        assert_eq!(next(&batch), Next::One(batch.len()));
        for n in 0..batch.len() {
            assert_eq!(next(&batch[..n]), Next::More, "{n}");
        }
        assert_eq!(next(&[&batch[..], b"Q"].concat()), Next::One(batch.len()));
        let q = m(b'Q', b"select 1\0");
        assert_eq!(next(&q), Next::One(q.len()));
        assert_eq!(next(&m(b'X', b"")), Next::Quit);
        assert_eq!(next(&[m(b'P', b"\0select 1\0\0\0"), m(b'H', b"")].concat()), Next::Prepare(22));
        assert_eq!(next(&[m(b'B', b"\0\0\0\0\0\0\0\0"), m(b'H', b"")].concat()), Next::Pass);
        assert_eq!(next(&m(b'd', b"x")), Next::Pass);
        assert_eq!(next(b"Q\x7f\0\0\0sel"), Next::Pass);
        assert_eq!(next(b"Q\0\0\0\0sel"), Next::Pass);
    }
}
