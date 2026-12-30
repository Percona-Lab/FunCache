//! One client connection and its server connection.

use super::auth::{Login, Verdict, relay};
use super::backend::{BackConn, Exec, ServerInfo, Want, can_replay, effective, exchange, rerun, rows};
use super::packed::Method;
use super::wire::{self, Conn, Expect, Io, answer, cap, error, frame, len3, parse_error, payload, put_nul, status};
use crate::app::{Acquired, App, FIRST_CONN_ID, Handle, Msg, Open};
use crate::cache::{Cmd, Ctx, Entry, Join, Key, Outcome, Spec, Stored, exact, wait};
use crate::dbload::{Held, Late, Waited};
use crate::invalidate::Old;
use crate::limiter::Work;
use crate::net::{Peer, Sock, proxy_header};
use crate::policy::{Grant, InTransaction, Mins, No, Policy, qualify};
use crate::prefetch::{insert, storable};
use crate::sql::{self, Block, Directive, Effect, Kind, Scan, SetVar};
use crate::stats::{Client, Digest, Doing, Source, TTLS_MS, add, inc, now_ms};
use crate::tenants::{Refused, Seat};
use crate::topology::Server;
use anyhow::{Context, Result, bail};
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::{Notify, mpsc};

struct Stmt {
    sql: Bytes,
    digest: Arc<Digest>,
    directive: Option<Directive>,
    canon: [u8; 32],
    effects: Vec<Effect>,
    params: u16,
    types: Bytes,
    long_data: bool,
}

#[derive(Clone)]
struct Plan {
    grant: Result<Grant, No>,
    tables: Arc<[String]>,
    mins: Mins,
}

struct Session {
    app: Arc<App>,
    port: Arc<Port>,
    client: Conn,
    back: BackConn,
    doing: Client,
    login: Login,
    peer: Peer,
    /// Whose privileges the session has: with the PROXY protocol, the same name can be different accounts.
    account: String,
    db: String,
    charset: u16,
    /// Last server status seen: transaction and autocommit state.
    status: u16,
    set_log: Vec<SetVar>,
    /// The session is in a state the proxy cannot describe, so nothing is cached.
    opaque: bool,
    locked: bool,
    temp: HashSet<String>,
    stmts: HashMap<u32, Stmt>,
    last_stmt: u32,
    /// When this session last wrote to a table.
    wrote: HashMap<String, u64>,
    wrote_all: u64,
    /// Written in the open transaction; stamped again when it ends.
    pending: Vec<Option<String>>,
    trx_wrote: bool,

    ctx: u128,
    /// Description of this state; made when it is needed.
    about: Option<Arc<Ctx>>,
    keyer: blake3::Hasher,
    generation: u64,
    policy: Arc<Policy>,
    plans: HashMap<u64, Plan>,

    id: u32,
    handle: Arc<Handle>,
    jobs: mpsc::Receiver<Msg>,
    /// Connected to read from replicas.
    reads: bool,
    /// To be closed as soon as the client can be expected to cope with it.
    leaving: bool,
    _at: Placed,
    seat: Seat,
    _member: Member,
    /// Taken from the limits for the current query, before its cost is known.
    guess: u64,
    /// What the current query holds of the limits of the database, for the user and the group.
    held: Vec<Held>,
    registered: bool,
    /// For statistics: where the current answer came from, and why it could not come from the cache.
    source: Option<Source>,
    why: Option<usize>,
}

/// Character sets in which a second byte can look like a quote or backslash.
fn unsafe_charset(id: u16) -> bool {
    matches!(id, 1 | 84 | 13 | 88 | 28 | 87 | 95 | 96 | 248..=250)
}
fn unsafe_charset_name(s: &str) -> bool {
    let s = s.to_lowercase();
    ["gbk", "sjis", "cp932", "big5", "gb18030"].iter().any(|c| s.contains(c))
}

/// Counts a session for its server.
struct Placed(Arc<Server>);
impl Placed {
    fn new(s: Arc<Server>) -> Self {
        s.sessions.fetch_add(1, Relaxed);
        Placed(s)
    }
}
impl Drop for Placed {
    fn drop(&mut self) {
        self.0.sessions.fetch_sub(1, Relaxed);
    }
}

/// Counts a session for its server group.
struct Member(Arc<App>);
impl Member {
    fn new(app: Arc<App>) -> Self {
        inc(&app.reg.t().connections);
        inc(&app.reg.open);
        Member(app)
    }
    /// Too many, this one included?
    fn full(&self) -> bool {
        let r = &self.0;
        let n = r.reg.open.load(Relaxed) + r.elsewhere.load(Relaxed);
        r.reg.open.load(Relaxed) > r.cfg.max_connections as u64
            || r.quota.load().max_connections.is_some_and(|m| n > m as u64)
    }
}
impl Drop for Member {
    fn drop(&mut self) {
        self.0.reg.open.fetch_sub(1, Relaxed);
    }
}

/// An address that clients connect to.
pub struct Port {
    /// Usually one. With several, the user decides.
    pub groups: Vec<Arc<App>>,
    /// Clients that connect here want to read from replicas.
    pub reads: bool,
}

impl Port {
    /// The group, if it does not depend on the user.
    fn only(&self) -> Option<&Arc<App>> {
        self.groups.first().filter(|a| self.groups.len() == 1 && a.cfg.users.is_empty())
    }
    fn group_of(&self, user: &str) -> Option<&Arc<App>> {
        let named = |a: &&Arc<App>| a.cfg.users.iter().any(|u| u == user);
        self.groups.iter().find(named).or_else(|| self.groups.iter().find(|a| a.cfg.users.is_empty()))
    }
    /// What to say to a client before it is known who it is: only what the servers of all groups can do.
    async fn greeting(&self) -> Result<ServerInfo> {
        let known = |a: &Arc<App>| -> Vec<Arc<ServerInfo>> {
            a.backend.servers.servers.load().iter().filter_map(|s| s.info.load_full()).collect()
        };
        // The group for everyone else sets the version.
        let mut groups: Vec<_> = self.groups.iter().collect();
        groups.sort_by_key(|a| !a.cfg.users.is_empty());
        let mut all: Vec<_> = groups.iter().flat_map(|a| known(a)).collect();
        if all.is_empty() {
            let reads = self.reads;
            let ask = |a: &Arc<App>| {
                let a = a.clone();
                Box::pin(async move { place(&a, reads, &mut vec![]).await })
            };
            let ask: Vec<_> = groups.iter().map(|a| ask(a)).collect();
            all.push(futures_util::future::select_ok(ask).await?.0.1);
        }
        let mut i = ServerInfo::clone(&all[0]);
        i.caps = all.iter().fold(i.caps, |c, o| c & o.caps);
        Ok(i)
    }
}

/// Why there is no server for a client. If the server gave a reason, clients and pools may know its code.
fn away(seq: u8, e: &anyhow::Error) -> Bytes {
    match e.downcast_ref::<wire::Refused>() {
        Some(wire::Refused(code, text)) => error(seq, *code, if *code == 1040 { "08004" } else { "HY000" }, text),
        None => error(seq, 1105, "HY000", "FunCache cannot reach the MySQL server"),
    }
}

async fn account(app: &App, back: &mut BackConn, l: &Login, peer: Peer) -> Result<String> {
    if !app.cfg.backend.proxy_protocol {
        return Ok(l.user.clone());
    }
    // Refused if the password has expired. The address also tells the accounts apart, but nothing is shared then.
    let r = rows(back, "SELECT CURRENT_USER() AS a").await.unwrap_or_default();
    let a = r.into_iter().next().and_then(|mut r| r.remove("a").flatten());
    Ok(a.unwrap_or_else(|| format!("{} from {:?}", l.user, peer.0.map(|a| a.ip()))))
}

/// Find a server for a new session.
async fn place(app: &Arc<App>, reads: bool, tried: &mut Vec<Arc<Server>>) -> Result<(Placed, Arc<ServerInfo>)> {
    loop {
        let s = app.backend.choose(reads, app.cfg.reads.fallback, tried).await?;
        match app.backend.info(&s).await {
            Ok(i) => return Ok((Placed::new(s), i)),
            Err(e) if reads && tried.len() < 3 && app.backend.servers.monitored() => {
                tracing::warn!("{e:#}");
                tried.push(s);
            }
            Err(e) => return Err(e),
        }
    }
}

pub async fn serve(port: Arc<Port>, sock: Sock, peer: Peer) {
    let id = port.groups[0].common.conn_id();
    let login = tokio::time::timeout(Duration::from_secs(30), accept(&port, Conn::new(sock), peer, id)).await;
    match login {
        Ok(Ok(Some(mut s))) => {
            let (app, reads) = (s.app.clone(), port.reads);
            let cut = Arc::new(Notify::new());
            let open = Open {
                id: s.back.id,
                server: s.back.server.clone(),
                user: s.login.user.clone().into(),
                reads,
                to: s.handle.jobs.clone(),
                wrong_since: AtomicU64::new(0),
                told: AtomicBool::new(false),
                cut: cut.clone(),
            };
            app.conn_ids.insert(id, open);
            // The servers may have changed during the login.
            s.leaving = app.conn_ids.get(&id).is_some_and(|o| !app.right_server(&o));
            if app.suspended(&s.login.user) {
                cut.notify_one();
            }
            let r = tokio::select! {
                r = s.run() => r,
                _ = cut.notified() => Err(anyhow::anyhow!("the server is gone")),
            };
            app.conn_ids.remove(&id);
            s.unregister();
            match r {
                Ok(()) => {
                    drop(s.client);
                    app.backend.give_back(s.back).await;
                }
                Err(e) => {
                    tracing::debug!("{peer}: {e:#}");
                    // With TLS this says goodbye, without which some client libraries get confused.
                    let _ = tokio::time::timeout(Duration::from_secs(1), s.client.io.shutdown()).await;
                }
            }
        }
        Ok(Ok(None)) => {}
        Ok(Err(e)) => tracing::debug!("{peer}: login: {e:#}"),
        Err(_) => tracing::debug!("{peer}: login timed out"),
    }
}

async fn accept(port: &Arc<Port>, mut client: Conn, mut peer: Peer, id: u32) -> Result<Option<Session>> {
    const FULL: &str = "Too many connections (FunCache)";
    let reads = port.reads;
    let common = port.groups[0].common.clone();
    let mut member = port.only().map(|a| Member::new(a.clone()));
    if common.open.load(Relaxed) > common.cfg.max_connections as u64 || member.as_ref().is_some_and(Member::full) {
        inc(&port.groups[0].reg.t().too_many_connections);
        client.send(&wire::early(&error(0, 1040, "08004", FULL))).await?;
        return Ok(None);
    }
    let mut tried = vec![];
    let mut placed = None;
    let info = if let Some(m) = &member {
        match place(&m.0, reads, &mut tried).await {
            Ok((at, i)) => {
                placed = Some(at);
                Ok(i)
            }
            Err(e) => Err(e),
        }
    } else {
        port.greeting().await.map(Arc::new)
    };
    let info = match info {
        Ok(i) => i,
        Err(e) => {
            tracing::warn!("{}: {e:#}", port.groups[0].cfg.cluster);
            client.send(&wire::early(&away(0, &e))).await?;
            return Ok(None);
        }
    };
    let offered = effective(cap::OFFERED, info.caps)
        | if common.tls.is_some() { cap::SSL } else { 0 }
        | common.cfg.compression.iter().fold(0, |c, m| c | m.cap());
    let mut salt = [0u8; 20];
    aws_lc_rs::rand::fill(&mut salt).ok().context("random numbers")?;
    salt.iter_mut().for_each(|b| *b = b'!' + *b % 90);
    let mut g = BytesMut::new();
    g.put_u8(10);
    put_nul(&mut g, info.version.as_bytes());
    g.put_u32_le(id);
    put_nul(&mut g, &salt[..8]);
    g.put_u16_le(offered as u16);
    g.put_u8(info.charset);
    g.put_u16_le(status::AUTOCOMMIT);
    g.put_u16_le((offered >> 16) as u16);
    g.put_u8(21);
    g.put_bytes(0, 10);
    put_nul(&mut g, &salt[8..]);
    put_nul(&mut g, info.plugin.as_bytes());
    client.send_packet(0, &g).await?;

    // Read the first answer without reading ahead: TLS may start right behind it.
    let mut head = [0u8; 4];
    if client.io.read_exact(&mut head).await.is_err() {
        return Ok(None); // a port check
    }
    // The greeting does not wait for a balancer's header, so that its health checks work without one, too.
    if peer.0.is_some_and(|a| common.cfg.proxy_protocol_from.iter().any(|n| n.contains(a.ip()))) {
        if let Some(from) = proxy_header(&mut client.io, head).await? {
            peer = from.map_or(peer, |a| Peer(Some(a)));
            client.io.read_exact(&mut head).await?;
        }
    }
    anyhow::ensure!(len3(&head) <= 1 << 20, "oversized login packet");
    let mut p = vec![0; len3(&head)];
    client.io.read_exact(&mut p).await?;
    let mut seq = head[3];
    let mut p = Bytes::from(p);
    if p.len() == 32 && p[1] & (cap::SSL >> 8) as u8 != 0 {
        let acc = common.tls.as_ref().context("client asked for TLS, which is off")?;
        let Io::Plain(s) = std::mem::replace(&mut client.io, Io::Gone) else { bail!("already encrypted") };
        client.io = Io::Server(Box::new(acc.accept(s).await.context("TLS with the client")?));
        (seq, p) = client.packet().await?;
    }
    let login = Login::parse(&p).context("bad login packet")?;
    if login.caps & cap::PLUGIN_AUTH == 0 || login.caps & cap::PROTOCOL_41 == 0 {
        client
            .send(&error(seq + 1, 1251, "08004", "FunCache needs a client that supports authentication plugins"))
            .await?;
        return Ok(None);
    }
    if member.is_none() {
        let Some(a) = port.group_of(&login.user) else {
            client.send(&stranger(seq.wrapping_add(1), &login.user)).await?;
            return Ok(None);
        };
        let m = member.insert(Member::new(a.clone()));
        if m.full() {
            inc(&a.reg.t().too_many_connections);
            client.send(&error(seq.wrapping_add(1), 1040, "08004", FULL)).await?;
            return Ok(None);
        }
        // A server that was not known yet when the client was greeted may be able to do less than the others.
        let caps = login.caps & offered;
        let same = |i: &ServerInfo| (effective(caps, i.caps) ^ effective(caps, info.caps)) & !cap::CONNECT_ATTRS == 0;
        let e = match place(a, reads, &mut tried).await {
            Ok((at, i)) if same(&i) => {
                placed = Some(at);
                None
            }
            Ok(_) => {
                const AGAIN: &str = "FunCache has just learned what this MySQL server can do; please connect again";
                Some(error(seq.wrapping_add(1), 1105, "HY000", AGAIN))
            }
            Err(e) => {
                tracing::warn!("{}: {e:#}", a.cfg.cluster);
                Some(away(seq.wrapping_add(1), &e))
            }
        };
        if let Some(e) = e {
            client.send(&e).await?;
            return Ok(None);
        }
    }
    let (Some(member), Some(mut at)) = (member, placed) else { bail!("no server") };
    let app = &member.0.clone();
    let (mut back, reply, pooled) = loop {
        let e = match app.backend.begin_login(&at.0, &login, peer).await {
            Ok(x) => break x,
            Err(e) => e,
        };
        tracing::warn!("{}: {e:#}", app.cfg.cluster);
        // Another replica may work. Nothing has been sent to the client about this yet.
        tried.push(at.0.clone());
        let next = app.backend.choose(reads, app.cfg.reads.fallback, &tried);
        match if reads && tried.len() < 4 { next.await.ok() } else { None } {
            Some(s) if !tried.iter().any(|t| Arc::ptr_eq(t, &s)) => at = Placed::new(s),
            _ => {
                client.send(&away(seq.wrapping_add(1), &e)).await?;
                return Ok(None);
            }
        }
    };
    let ok = match relay(
        &mut client,
        &mut seq,
        &mut back.c,
        reply,
        &app.common.rsa,
        &login.user,
        app.cfg.backend.cleartext_logins,
    )
    .await?
    {
        Verdict::Ok(p) => p,
        Verdict::Denied(p) => {
            inc(&app.reg.t().auth_failed);
            client.send_packet(seq.wrapping_add(1), &p).await?;
            tracing::info!("{peer}: login of {:?} refused: {}", login.user, parse_error(&p).1);
            return Ok(None);
        }
    };
    if pooled {
        inc(&app.reg.t().pool_reused);
    } else {
        back.start_compression();
    }
    let account = account(app, &mut back, &login, peer).await?;
    let seat = match app.seat(&login.user) {
        Ok(s) => s,
        Err(why) => {
            client.send(&refused(app, why, seq.wrapping_add(1), &login.user)).await?;
            return Ok(None);
        }
    };
    let ok = strip_ok(&ok, back.caps);
    client.send_packet(seq.wrapping_add(1), &ok).await?;
    if login.caps & offered & cap::COMPRESS != 0 {
        client.compress(Method::Zlib(common.cfg.compression_level.into()));
    } else if login.caps & offered & cap::ZSTD != 0 {
        client.compress(Method::Zstd(login.zstd.into()));
    }
    let (tx, jobs) = mpsc::channel(1);
    let mut s = Session {
        app: app.clone(),
        port: port.clone(),
        client,
        back,
        doing: Client::new(app.clone()),
        peer,
        account,
        db: login.db.clone(),
        charset: login.charset,
        login,
        status: ok_status(&ok),
        set_log: vec![],
        opaque: false,
        locked: false,
        temp: HashSet::new(),
        stmts: HashMap::new(),
        last_stmt: 0,
        wrote: HashMap::new(),
        wrote_all: 0,
        pending: vec![],
        trx_wrote: false,
        ctx: 0,
        about: None,
        keyer: blake3::Hasher::new(),
        generation: 0,
        policy: app.policy.load_full(),
        plans: HashMap::new(),
        id,
        handle: Arc::new(Handle { idle_since: AtomicU64::new(0), jobs: tx }),
        jobs,
        reads,
        leaving: false,
        _at: at,
        _member: member,
        seat,
        guess: 0,
        held: vec![],
        registered: false,
        source: None,
        why: None,
    };
    s.rekey();
    Ok(Some(s))
}

fn refused(app: &App, why: Refused, seq: u8, user: &str) -> Bytes {
    match why {
        Refused::TooMany => {
            inc(&app.reg.t().too_many_connections);
            let m = format!("User {user} already has the allowed number of connections (FunCache)");
            error(seq, 1203, "42000", &m)
        }
        Refused::Suspended => {
            error(seq, 3118, "HY000", &format!("Access denied for user '{user}': suspended (FunCache)"))
        }
    }
}
/// Belongs to no server group of this port.
fn stranger(seq: u8, user: &str) -> Bytes {
    error(seq, 1045, "28000", &format!("Access denied for user '{user}': no server group for this user (FunCache)"))
}

/// The final OK of a login; what follows the warning count matters only to clients that track their session.
fn strip_ok(p: &Bytes, caps: u32) -> Bytes {
    if caps & cap::SESSION_TRACK == 0 && p.len() > 7 && p[1] == 0 && p[2] == 0 { p.slice(..7) } else { p.clone() }
}
fn ok_status(p: &[u8]) -> u16 {
    if p.len() >= 5 { u16::from_le_bytes([p[3], p[4]]) } else { status::AUTOCOMMIT }
}

/// A statement that may be answered from the cache.
struct Request<'a> {
    frame: &'a Bytes,
    key: Key,
    digest: &'a Arc<Digest>,
    directive: Option<Directive>,
    plan: Plan,
    cmd: Cmd,
    since: Instant,
}

impl Session {
    async fn run(&mut self) -> Result<()> {
        loop {
            let open = self.status & status::IN_TRANS != 0 || self.locked;
            self.doing.now(if open { Doing::InTransaction } else { Doing::Idle });
            if self.leaving && self.status & status::IN_TRANS == 0 && !self.locked && self.client.rbuf.is_empty() {
                return Err(anyhow::anyhow!("the servers have changed"));
            }
            let idle = self.registered && self.status & status::IN_TRANS == 0 && !self.locked;
            self.handle.idle_since.store(if idle { now_ms() } else { 0 }, Relaxed);
            let f = tokio::select! {
                biased;
                f = self.client.frame() => f?,
                n = self.back.c.fill() => {
                    // The server has something to say between commands: it is closing the connection.
                    if n? > 0 {
                        let _ = self.client.send(&self.back.c.rbuf).await;
                    }
                    bail!("server closed the connection");
                }
                Some(msg) = self.jobs.recv() => {
                    let Msg::Refresh(job) = msg else {
                        self.leaving = true;
                        continue;
                    };
                    self.handle.idle_since.store(0, Relaxed);
                    if let Some(behind) = self.behind_ms().filter(|_| job.spec.ctx.id == self.ctx && idle) {
                        // On error the connection is in an unknown state, so the session ends.
                        self.back.limit_time(self.app.db_timeout(&self.seat.0)).await?;
                        let mut x = rerun(&mut self.back, &job.spec, self.app.cfg.cache.max_result.0 as usize).await?;
                        x.behind_ms = behind;
                        let _ = job.reply.send(x);
                    }
                    continue;
                }
            };
            self.handle.idle_since.store(0, Relaxed);
            let Some(f) = f else { return Ok(()) };
            self.doing.now(Doing::Active);
            let start = self.app.cfg.stats.timing.then(Instant::now);
            let p = payload(&f);
            let Some(&c) = p.first() else { bail!("empty command") };
            // Before a key is computed: rules decide who shares results, which is part of the key.
            if self.app.policy.load().generation != self.generation {
                self.rekey();
            }
            let r = match c {
                0x01 => return Ok(()),
                0x02 => self.init_db(&f, &p).await,
                0x03 => self.query(f, p).await,
                0x04 | 0x1c => self.pass(&f, Expect::Rows).await.map(drop),
                0x09 => self.pass(&f, Expect::One).await.map(drop),
                0x11 => self.change_user(&f, &p).await,
                0x12 | 0x1e => return self.tunnel(&f).await,
                0x16 => self.prepare(&f, p).await,
                0x17 => self.execute(f, p).await,
                0x18 | 0x19 => {
                    // No response to these.
                    let id = p.get(1..5).map(|b| u32::from_le_bytes(b.try_into().unwrap())).unwrap_or(0);
                    if c == 0x19 {
                        self.stmts.remove(&id);
                    } else if let Some(s) = self.stmts.get_mut(&id) {
                        s.long_data = true;
                    }
                    self.back.c.command(&f).await.map_err(Into::into)
                }
                0x1a => {
                    let id = p.get(1..5).map(|b| u32::from_le_bytes(b.try_into().unwrap())).unwrap_or(0);
                    if let Some(s) = self.stmts.get_mut(&id) {
                        s.long_data = false;
                    }
                    self.pass(&f, Expect::Result).await.map(drop)
                }
                0x1f => self.reset(&f).await,
                0xfa => {
                    // MariaDB bulk execute: a write to the statement's tables.
                    let id = p.get(1..5).map(|b| u32::from_le_bytes(b.try_into().unwrap())).unwrap_or(0);
                    let known = self.stmts.get(&id).map(|s| (s.effects.clone(), Some(s.digest.clone())));
                    let (fx, d) = known.unwrap_or((vec![Effect::Write(None)], None));
                    self.write(&f, d, fx, true).await
                }
                _ => self.pass(&f, Expect::Result).await.map(drop),
            };
            r?;
            if let (Some(source), Some(start)) = (self.source.take(), start) {
                self.app.reg.t().times.of(source).record(start.elapsed().as_micros() as u64);
            }
        }
    }

    /// Send a command to the server and its response to the client.
    async fn pass(&mut self, f: &[u8], e: Expect) -> Result<Exec> {
        self.pass_with(f, e, Want::default()).await
    }
    async fn pass_with(&mut self, f: &[u8], e: Expect, w: Want<'_>) -> Result<Exec> {
        let x = exchange(&mut self.back.c, Some(&mut self.client), f, e, self.back.caps, w).await?;
        self.after(&x);
        Ok(x)
    }

    /// Follow the transaction state after a response.
    fn after(&mut self, x: &Exec) {
        if let Some(s) = x.status {
            self.status = s & !status::SESSION_CHANGED;
        }
        // An error can end a transaction (deadlock) without saying so. Until the next status arrives the
        // proxy assumes the transaction is still open, which only means less caching.
        if x.status.is_some() && self.status & status::IN_TRANS == 0 {
            self.trx_wrote = false;
            if !self.pending.is_empty() {
                let p = std::mem::take(&mut self.pending);
                p.into_iter().for_each(|t| self.stamp(t));
            }
        }
    }

    fn stamp(&mut self, table: Option<String>) {
        let now = now_ms();
        match table {
            Some(t) if self.wrote.len() < 500 => drop(self.wrote.insert(t, now)),
            _ => {
                self.wrote.clear();
                self.wrote_all = now;
            }
        }
    }

    /// Take note of what successful statements did to the session.
    fn apply(&mut self, effects: Vec<Effect>, x: &Exec) {
        let failed = x.error.is_some();
        let many = effects.len() > 1;
        let mut changed = false;
        for e in effects {
            if let Effect::Write(t) = e {
                // Also after errors: part of the work may have been done.
                let ts: Vec<Option<String>> = match t {
                    Some(v) => v.into_iter().map(|t| Some(qualify(&t, &self.db))).collect(),
                    None => vec![None],
                };
                for t in ts {
                    self.stamp(t.clone());
                    if self.status & status::IN_TRANS != 0 {
                        self.trx_wrote = true;
                        self.pending.push(t);
                    }
                }
                continue;
            }
            if e == Effect::None {
                continue;
            }
            if failed && !many {
                continue;
            }
            if failed {
                // Unknown which statements of the batch ran.
                self.opaque = true;
                continue;
            }
            match e {
                Effect::Set { vars, opaque } => {
                    self.opaque |= opaque;
                    if opaque
                        || vars
                            .iter()
                            .any(|v| v.name.contains("max_execution_time") || v.name.contains("max_statement_time"))
                    {
                        // Set ours again before the next query.
                        self.back.limit_ms = 0;
                    }
                    for v in vars {
                        self.opaque |= unsafe_charset_name(&v.sql);
                        if v.name == "names" {
                            self.set_log.retain(|o| {
                                sql::AROUND_NAMES.contains(&o.name.as_str())
                                    || !o.name.starts_with("character_set_") && o.name != "collation_connection"
                            });
                        }
                        if !v.chained {
                            self.set_log.retain(|o| o.name != v.name);
                        }
                        if self.set_log.len() > 100 {
                            self.opaque = true;
                        } else {
                            self.set_log.push(v);
                        }
                        changed = true;
                    }
                }
                Effect::Use(db) => {
                    self.db = db;
                    changed = true;
                }
                Effect::Opaque => {
                    // CALL and EXECUTE can set variables, create temporary tables and write anywhere.
                    self.opaque = true;
                    self.stamp(None);
                    if self.status & status::IN_TRANS != 0 {
                        self.trx_wrote = true;
                        self.pending.push(None);
                    }
                }
                Effect::TempTable(t) => drop(self.temp.insert(t)),
                Effect::LockTables => self.locked = true,
                Effect::UnlockTables => self.locked = false,
                Effect::Kill(_) | Effect::None | Effect::Write(_) => {}
            }
        }
        if changed {
            self.rekey();
        }
    }

    /// Recompute everything derived from session state and rules.
    fn rekey(&mut self) {
        self.unregister();
        self.policy = self.app.policy.load_full();
        self.generation = self.policy.generation;
        self.plans.clear();
        // Sorted, so that sessions that made the same settings in a different order share results. Entries of
        // one variable keep their order; character set names come first because they imply other settings.
        let place = |v: &SetVar| if v.name == "names" || sql::AROUND_NAMES.contains(&v.name.as_str()) { 0 } else { 1 };
        self.set_log.sort_by(|a, b| match (place(a), place(b)) {
            (0, 0) => std::cmp::Ordering::Equal,
            (1, 1) => a.name.cmp(&b.name),
            (x, y) => x.cmp(&y),
        });
        let mut h = blake3::Hasher::new();
        let mut put = |b: &[u8]| {
            h.update(&(b.len() as u32).to_le_bytes());
            h.update(b);
        };
        put(b"funcache-1");
        put(self.app.cfg.cluster.as_bytes());
        put(self.db.as_bytes());
        put(&self.charset.to_le_bytes());
        put(&(self.back.caps & cap::IN_KEY).to_le_bytes());
        for s in &self.set_log {
            put(s.sql.as_bytes());
        }
        if self.reads && !self.app.cfg.reads.share_results {
            put(b"replica");
        }
        put(b"");
        let mut ctx = h.clone();
        ctx.update(self.account.as_bytes());
        self.ctx = first16(ctx);
        self.about = None;
        let (tag, scope) = match self.policy.group(&self.login.user) {
            Some(g) => (b"g", g),
            None => (b"u", self.account.as_str()),
        };
        h.update(tag);
        h.update(&(scope.len() as u32).to_le_bytes());
        h.update(scope.as_bytes());
        self.keyer = h;
    }

    /// How old the data of this session's server can be. None = unknown.
    fn behind_ms(&self) -> Option<u64> {
        self.app.backend.behind_ms(&self.back.server)
    }

    fn about(&mut self) -> Arc<Ctx> {
        let new = || {
            Arc::new(Ctx {
                id: self.ctx,
                user: self.login.user.clone(),
                db: self.db.clone(),
                charset: self.charset,
                caps: self.back.caps,
                set_log: self.set_log.iter().map(|s| s.sql.clone()).collect(),
                replayable: can_replay(self.charset),
                stats: self.app.reg.stripes.clone(),
                tenant: self.seat.0.clone(),
            })
        };
        self.about.get_or_insert_with(new).clone()
    }

    /// Make this session available for refreshes. Done only once it uses cached queries.
    fn register(&mut self) {
        if !self.registered {
            self.registered = true;
            self.app.sessions.entry(self.ctx).or_default().insert(self.id as u64, self.handle.clone());
        }
    }
    fn unregister(&mut self) {
        if std::mem::take(&mut self.registered) {
            if let Some(mut m) = self.app.sessions.get_mut(&self.ctx) {
                m.remove(&(self.id as u64));
            }
            self.app.sessions.remove_if(&self.ctx, |_, m| m.is_empty());
        }
    }

    /// After a reset of the session or another login.
    fn clear_state(&mut self) {
        self.back.limit_ms = 0;
        self.set_log.clear();
        self.opaque = false;
        self.locked = false;
        self.temp.clear();
        self.stmts.clear();
        self.trx_wrote = false;
        // Ending the transaction rolled it back, so nothing pending became visible.
        self.pending.clear();
    }

    async fn init_db(&mut self, f: &Bytes, p: &Bytes) -> Result<()> {
        let x = self.pass(f, Expect::Result).await?;
        if x.error.is_none() {
            self.db = String::from_utf8_lossy(&p[1..]).into_owned();
            self.rekey();
        }
        Ok(())
    }

    async fn reset(&mut self, f: &Bytes) -> Result<()> {
        let x = self.pass(f, Expect::Result).await?;
        if x.error.is_none() {
            self.clear_state();
            // The character set of the login is lost; the server default applies.
            self.charset = u16::MAX;
            self.rekey();
        }
        Ok(())
    }

    async fn change_user(&mut self, f: &Bytes, p: &Bytes) -> Result<()> {
        let l = Login::parse_change_user(p, self.back.caps).context("bad COM_CHANGE_USER")?;
        // Another group has other servers, so that takes another connection.
        let here = |a: &Arc<App>| Arc::ptr_eq(a, &self.app);
        if self.port.only().is_none() && !self.port.group_of(&l.user).is_some_and(here) {
            self.client.send(&stranger(f[3].wrapping_add(1), &l.user)).await?;
            bail!("user of another server group");
        }
        self.unregister();
        self.back.c.command(&frame(0, &l.change_user(&self.peer.to_string()))).await?;
        let r = self.back.c.packet().await?;
        let mut seq = f[3];
        match relay(
            &mut self.client,
            &mut seq,
            &mut self.back.c,
            r,
            &self.app.common.rsa,
            &l.user,
            self.app.cfg.backend.cleartext_logins,
        )
        .await?
        {
            Verdict::Ok(ok) => {
                self.seat = match self.app.seat(&l.user) {
                    Ok(s) => s,
                    Err(why) => {
                        self.client.send(&refused(&self.app, why, seq.wrapping_add(1), &l.user)).await?;
                        bail!("user refused");
                    }
                };
                self.account = account(&self.app, &mut self.back, &l, self.peer).await?;
                if let Some(o) = self.app.conn_ids.get(&self.id) {
                    *o.user.lock() = l.user.clone();
                }
                let ok = strip_ok(&ok, self.back.caps);
                self.client.send_packet(seq.wrapping_add(1), &ok).await?;
                self.status = ok_status(&ok);
                self.db = l.db.clone();
                self.charset = l.charset;
                self.back.user = l.user.clone();
                self.login = l;
                self.wrote.clear();
                self.clear_state();
                self.rekey();
                Ok(())
            }
            Verdict::Denied(e) => {
                inc(&self.app.reg.t().auth_failed);
                self.client.send_packet(seq.wrapping_add(1), &e).await?;
                bail!("change user refused");
            }
        }
    }

    /// Replication stream: no more request/response structure to follow.
    async fn tunnel(&mut self, f: &Bytes) -> Result<()> {
        self.back.c.command(f).await?;
        tokio::io::copy_bidirectional(&mut self.client.io, &mut self.back.c.io).await?;
        bail!("replication stream ended")
    }

    async fn query(&mut self, mut f: Bytes, mut p: Bytes) -> Result<()> {
        let q = p.slice(1..);
        let sc = sql::scan(&q, self.status & status::NO_BACKSLASH_ESCAPES != 0);
        let d = self.app.reg.digest(&q, &sc);
        if let Some(s) = sc.without_hints(&p) {
            f = frame(0, &s);
            p = s.into();
        }
        if d.shape.kind == Kind::Select && d.shape.block != Some(Block::MultiStatement) {
            let mut h = self.keyer.clone();
            h.update(b"Q");
            canon(&mut h, &q, &sc);
            let key = first16(h);
            return self.select(&f, key, &d, sc.directive, Cmd::Query(p.slice(1..))).await;
        }
        self.count(&d, Err(No::Block(d.shape.block.unwrap_or(Block::NotSelect))));
        let fx = sql::effects(&q, &sc);
        if let [Effect::Kill(n)] = fx[..] {
            // Clients know the proxy's connection id, the server its own.
            let real = u32::try_from(n).ok().filter(|n| *n >= FIRST_CONN_ID).and_then(|n| {
                self.app.conn_ids.get(&n).filter(|o| Arc::ptr_eq(&o.server, &self.back.server)).map(|o| o.id)
            });
            if let Some(real) = real {
                let s = String::from_utf8_lossy(&p).replace(&n.to_string(), &real.to_string());
                f = frame(0, s.as_bytes());
            }
        }
        let begins = sql::begins(&q, &sc);
        self.write(&f, Some(d), fx, begins).await
    }

    /// Anything but SELECT. SET, COMMIT, KILL and the like never wait.
    async fn write(&mut self, f: &Bytes, d: Option<Arc<Digest>>, fx: Vec<Effect>, wait: bool) -> Result<()> {
        if wait || fx.iter().any(|e| matches!(e, Effect::Write(_) | Effect::TempTable(_) | Effect::Opaque)) {
            if let Some(d) = &d {
                self.wait_for_units(d).await;
            }
            if !self.enter_database(f, d.as_deref(), Instant::now()).await? {
                return Ok(());
            }
        }
        let x = self.pass(f, answer(f)).await?;
        if let Some(d) = d {
            self.ran(&d, &x);
        }
        self.apply(fx, &x);
        Ok(())
    }

    /// Before a query runs on the database: wait until the limits of the user and the group allow it.
    /// false = they did not in time, and the client has got an error.
    async fn enter_database(&mut self, f: &Bytes, d: Option<&Digest>, since: Instant) -> Result<bool> {
        let app = self.app.clone();
        let tenant = self.seat.0.clone();
        // Not between a statement and the question what it did.
        if d.is_none_or(|d| d.shape.block != Some(Block::SessionFunction)) {
            self.back.limit_time(app.db_timeout(&tenant)).await?;
        }
        if !tenant.db.on() && !app.db.on() {
            return Ok(true);
        }
        // Others may be waiting for this session.
        let free = self.locked || self.status & status::IN_TRANS != 0;
        let c = d.map(|d| &d.c);
        let guess = c.and_then(|c| c.backend_us.load(Relaxed).checked_div(c.backend_calls.load(Relaxed))).unwrap_or(0);
        let mut wait = std::pin::pin!(async {
            let (mut held, mut all) = (vec![], Waited::default());
            for (l, who) in [(&tenant.db, "user"), (&app.db, "server group")] {
                if l.on() {
                    let (h, w) = l.enter(since, guess, free).await.map_err(|e| (e, who))?;
                    held.push(h);
                    all = Waited { time: all.time + w.time, would: all.would || w.would };
                }
            }
            Ok::<_, (Late, &str)>((held, all))
        });
        // Do not run it for a client that has gone meanwhile.
        let mut watch = true;
        let r = loop {
            tokio::select! {
                biased;
                r = &mut wait => break r,
                n = self.client.fill(), if watch => {
                    anyhow::ensure!(n? > 0, "client connection lost");
                    watch = false;
                }
            }
        };
        let (t, u) = (app.reg.t(), tenant.u());
        let us = match &r {
            Ok((_, w)) => w.time.as_micros() as u64,
            Err(_) => since.elapsed().as_micros() as u64,
        };
        if us > 0 {
            [&t.db_waited, &u.db_waited].into_iter().for_each(inc);
            [&t.db_waited_us, &u.db_waited_us].into_iter().for_each(|c| add(c, us));
        }
        match r {
            Ok((held, w)) => {
                [&t.db_would_wait, &u.db_would_wait].into_iter().for_each(|c| add(c, w.would as u64));
                self.held = held;
                Ok(true)
            }
            Err((Late(why), who)) => {
                [&t.db_refused, &u.db_refused].into_iter().for_each(inc);
                self.source = None;
                let name = if who == "user" { &tenant.name } else { &app.cfg.cluster };
                let m = format!("{who} '{name}': {why} (FunCache)");
                self.client.send(&error(f[3].wrapping_add(1), 1226, "42000", &m)).await?;
                Ok(false)
            }
        }
    }

    async fn prepare(&mut self, f: &Bytes, p: Bytes) -> Result<()> {
        let sql = p.slice(1..);
        let sc = sql::scan(&sql, self.status & status::NO_BACKSLASH_ESCAPES != 0);
        let sent = sc.without_hints(&p).map(Bytes::from);
        let x = match &sent {
            Some(s) => self.pass(&frame(0, s), Expect::Prepare).await?,
            None => self.pass(f, Expect::Prepare).await?,
        };
        self.charge(Work::Pass, x.bytes);
        if let Some((id, params)) = x.stmt.filter(|_| x.error.is_none()) {
            let digest = self.app.reg.digest(&sql, &sc);
            let mut h = blake3::Hasher::new();
            canon(&mut h, &sql, &sc);
            let effects = if digest.shape.kind == Kind::Select { vec![] } else { sql::effects(&sql, &sc) };
            let st = Stmt {
                sql: exact(&sent.map_or(sql, |s| s.slice(1..))),
                digest,
                directive: sc.directive,
                canon: *h.finalize().as_bytes(),
                effects,
                params,
                types: Bytes::new(),
                long_data: false,
            };
            self.stmts.insert(id, st);
            self.last_stmt = id;
        }
        Ok(())
    }

    async fn execute(&mut self, f: Bytes, p: Bytes) -> Result<()> {
        let mut id = p.get(1..5).map(|b| u32::from_le_bytes(b.try_into().unwrap())).unwrap_or(0);
        if id == u32::MAX {
            id = self.last_stmt; // MariaDB: the statement just prepared
        }
        let Some(st) = self.stmts.get_mut(&id) else { return self.pass(&f, answer(&f)).await.map(drop) };
        // Bring the parameters into one form: with types, which clients send only the first time.
        let n = st.params as usize;
        let mut exec = (!st.long_data && p.len() >= 10).then(|| p.slice(5..));
        if n > 0 {
            let nulls = 10 + n.div_ceil(8);
            match p.get(nulls) {
                Some(1) if p.len() >= nulls + 1 + 2 * n => {
                    st.types = exact(&p.slice(nulls + 1..nulls + 1 + 2 * n));
                }
                Some(0) if !st.types.is_empty() => {
                    let mut b = BytesMut::with_capacity(p.len() + 2 * n);
                    b.extend_from_slice(&p[5..nulls]);
                    b.put_u8(1);
                    b.extend_from_slice(&st.types);
                    b.extend_from_slice(&p[nulls + 1..]);
                    exec = exec.map(|_| b.freeze());
                }
                _ => exec = None,
            }
        }
        // Flags other than 0 ask for a cursor.
        let exec = exec.filter(|e| e[0] == 0);
        let (d, dir) = (st.digest.clone(), st.directive);
        if let (Kind::Select, Some(exec)) = (d.shape.kind, exec) {
            let mut h = self.keyer.clone();
            h.update(b"S");
            h.update(&st.canon);
            h.update(&exec);
            let sql = st.sql.clone();
            return self.select(&f, first16(h), &d, dir, Cmd::Stmt { sql, exec }).await;
        }
        let fx = st.effects.clone();
        self.count(&d, Err(No::Block(d.shape.block.unwrap_or(Block::NotSelect))));
        self.write(&f, Some(d), fx, false).await
    }

    fn count(&mut self, d: &Digest, r: Result<(), No>) {
        let t = self.app.reg.t();
        inc(&t.queries);
        inc(&self.seat.0.u().queries);
        inc(&d.c.calls);
        let now = now_ms();
        if d.last_seen.load(Relaxed) != now {
            d.last_seen.store(now, Relaxed);
        }
        self.source = Some(Source::Miss);
        self.why = None;
        if let Err(no) = r {
            inc(&t.bypass);
            inc(&t.not_cached[no.index()]);
            self.source = Some(Source::Direct);
            self.why = Some(no.index());
            let mut last = d.last_no.lock();
            if *last != Some(no) {
                *last = Some(no);
            }
        }
    }

    /// A result was there, but outdated.
    fn count_old(&self, d: &Digest, tables: &[String], why: Option<Old>) {
        let t = self.app.reg.t();
        match why {
            Some(Old::Changed(age, table)) => {
                inc(&t.changed);
                inc(&d.c.changed);
                for i in (0..TTLS_MS.len()).filter(|i| age < TTLS_MS[*i]) {
                    inc(&t.changed_age[i]);
                    inc(&d.c.changed_age[i]);
                }
                table.into_iter().for_each(|i| self.app.changes.spoiled(&tables[i]));
            }
            Some(Old::Unconfirmed) => inc(&t.unconfirmed),
            None => {}
        }
    }

    /// Before a query: wait if the user or the server group has used up its request units.
    /// Not in a transaction or with locked tables, where others may be waiting for this session.
    async fn wait_for_units(&mut self, d: &Digest) {
        let (mine, group) = (&self.seat.0.limit, &self.app.limit);
        if !mine.on() && !group.on() || self.locked || self.status & status::IN_TRANS != 0 {
            return;
        }
        // At least an answer from memory, as large as others of this pattern. The rest is settled at the end.
        let bytes = d.c.bytes.load(Relaxed).checked_div(d.c.backend_calls.load(Relaxed)).unwrap_or(0);
        let guess = Work::Local.cost(bytes);
        let waited =
            [mine.take(guess, None).await, group.take(guess, None).await].into_iter().flatten().sum::<Duration>();
        self.guess = guess;
        // Less than that is not a limit, only the time to ask FoundationDB.
        if waited >= Duration::from_millis(10) {
            let us = waited.as_micros() as u64;
            let (t, u) = (self.app.reg.t(), self.seat.0.u());
            inc(&t.waited);
            add(&t.waited_us, us);
            inc(&u.waited);
            add(&u.waited_us, us);
        }
    }
    fn charge(&mut self, w: Work, bytes: u64) {
        let guess = std::mem::take(&mut self.guess);
        self.app.charge(&self.seat.0, guess, w.cost(bytes));
    }

    /// The server ran a query for the client.
    fn ran(&mut self, d: &Digest, x: &Exec) {
        self.held.drain(..).for_each(|h| h.done(x.us));
        if self.back.limit_ms > 0 && matches!(x.error, Some(3024 | 1969)) {
            [&self.app.reg.t().db_timed_out, &self.seat.0.u().db_timed_out].into_iter().for_each(inc);
        } else if self.seat.0.db.overran(x.us) || self.app.db.overran(x.us) {
            [&self.app.reg.t().db_overran, &self.seat.0.u().db_overran].into_iter().for_each(inc);
        }
        self.charge(if self.why.is_some() { Work::Pass } else { Work::Fill }, x.bytes);
        self.app.reg.backend(d, x.us, x.bytes, x.error.is_some());
        let t = self.app.reg.t();
        let source = if let Some(i) = self.why {
            add(&t.not_cached_us[i], x.us);
            Source::Direct
        } else {
            Source::Miss
        };
        add(&t.bytes[source as usize], x.bytes);
        add(&self.seat.0.u().backend_us, x.us);
        add(&self.seat.0.u().sent_bytes, x.bytes);
    }

    /// Count an answer that did not need the server.
    fn served(&mut self, d: &Digest, source: Source, bytes: usize, saved_us: u64) {
        self.source = Some(source);
        let t = self.app.reg.t();
        let (all, one) = match source {
            Source::Local => (&t.hit_local, &d.c.hit_local),
            Source::Shared => (&t.hit_shared, &d.c.hit_shared),
            Source::Waited => (&t.coalesced, &d.c.coalesced),
            Source::Miss | Source::Direct => return,
        };
        let work = if let Source::Shared = source { Work::Shared } else { Work::Local };
        inc(all);
        inc(one);
        add(&t.bytes[source as usize], bytes as u64);
        add(&t.saved_us, saved_us);
        let u = self.seat.0.u();
        inc(&u.from_cache);
        add(&u.saved_us, saved_us);
        add(&u.sent_bytes, bytes as u64);
        add(&d.c.saved_us, saved_us);
        self.charge(work, bytes as u64);
    }

    fn plan(&mut self, d: &Digest, dir: Option<Directive>) -> Plan {
        if dir.is_none() {
            if let Some(p) = self.plans.get(&d.id) {
                return p.clone();
            }
        }
        let (user, tables) = (&self.login.user, d.shape.tables.iter().map(|t| qualify(t, &self.db)));
        let tables: Arc<[String]> = tables.collect();
        let p = Plan {
            grant: self.policy.decide(user, &self.db, d, dir),
            mins: self.policy.mins(user, d, &tables, dir, self.app.changes.min_ttl),
            tables,
        };
        if dir.is_none() {
            if self.plans.len() > 1000 {
                self.plans.clear();
            }
            self.plans.insert(d.id, p.clone());
        }
        p
    }

    /// Can this session use cached results for the query right now?
    fn allowed(&self, d: &Digest) -> Result<(), No> {
        if self.opaque
            || self.locked
            || unsafe_charset(self.charset)
            || (!self.temp.is_empty()
                && d.shape.tables.iter().any(|t| self.temp.contains(t.rsplit('.').next().unwrap_or(t))))
        {
            return Err(No::SessionState);
        }
        if self.status & (status::IN_TRANS | status::AUTOCOMMIT) != status::AUTOCOMMIT {
            let u = self.policy.rules.users.get(&self.login.user).and_then(|u| u.in_transaction);
            if u.unwrap_or(self.app.cfg.cache.in_transaction) == InTransaction::Never || self.trx_wrote {
                return Err(No::InTransaction);
            }
        }
        Ok(())
    }

    /// Results must be newer than this: flushes and the session's own writes.
    fn floor(&self, d: &Digest, tables: &[String]) -> u64 {
        let mut t = self.policy.flushed_at(&d.id_text, tables);
        if self.app.cfg.cache.read_your_writes {
            t = t.max(self.wrote_all);
            if !self.wrote.is_empty() {
                t = if d.shape.tables_unknown {
                    t.max(self.wrote.values().copied().max().unwrap_or(0))
                } else {
                    tables.iter().filter_map(|x| self.wrote.get(x)).copied().fold(t, u64::max)
                };
            }
        }
        t
    }

    async fn select(
        &mut self,
        f: &Bytes,
        key: Key,
        d: &Arc<Digest>,
        directive: Option<Directive>,
        cmd: Cmd,
    ) -> Result<()> {
        let plan = self.plan(d, directive);
        let ok = plan.grant.map(drop).and_then(|_| self.allowed(d));
        self.count(d, ok);
        self.wait_for_units(d).await;
        let since = Instant::now();
        if ok.is_err() || len3(f) == 0xff_ffff {
            return self.direct(f, key, d, since).await;
        }
        self.cached(Request { frame: f, key, digest: d, directive, plan, cmd, since }).await
    }

    /// Run on the server without storing the result.
    async fn direct(&mut self, f: &Bytes, key: Key, d: &Digest, since: Instant) -> Result<()> {
        if !self.enter_database(f, Some(d), since).await? {
            return Ok(());
        }
        let hash = d.shape.block.is_none() && self.app.reg.sampled(d, key);
        let x = self.pass_with(f, Expect::Result, Want { hash, ..Default::default() }).await?;
        self.ran(d, &x);
        if hash && x.error.is_none() {
            self.app.reg.sample(d, key, Some(x.hash));
        }
        Ok(())
    }

    async fn reply(&mut self, e: &Entry, source: Source) -> Result<()> {
        e.hits.fetch_add(1, Relaxed);
        let d = &e.spec.digest;
        self.served(d, source, e.len(), e.s.runtime_us);
        if self.app.reg.sampled(d, e.key) {
            self.app.reg.sample(d, e.key, None);
        }
        self.client.send(&e.wire_for(self.status)).await?;
        Ok(())
    }

    async fn cached(&mut self, r: Request<'_>) -> Result<()> {
        let app = self.app.clone();
        let local = app.local();
        let Ok(grant) = r.plan.grant else { return self.direct(r.frame, r.key, r.digest, r.since).await };
        self.register();
        let floor =
            if r.directive.is_some_and(|d| d.refresh) { now_ms() } else { self.floor(r.digest, &r.plan.tables) };
        let deadline = Instant::now() + app.cfg.cache.coalesce_timeout.get();
        let alone = self.policy.group(&self.login.user).is_none();
        // Inside a transaction the result may come from an old snapshot, which must not be given to others.
        let may_fill = self.status & status::IN_TRANS == 0;
        // The rules may allow a shorter age now than when the result was stored.
        let young = |s: &Stored| s.expires.min(s.created + grant.ttl_ms) > now_ms() && s.created > floor;
        // Found, but the data has changed since.
        let (changes, tables, mins) = (&app.changes, &r.plan.tables, &r.plan.mins);
        let old = Mutex::new(None);
        let current = |x: Result<(), Old>| match x {
            Ok(()) => true,
            Err(why) => {
                *old.lock() = Some(why);
                false
            }
        };
        let fresh = |e: &Entry| young(&e.s) && current(changes.check_entry(e, tables, mins));
        if r.digest.ttl_ms.load(Relaxed) != grant.ttl_ms {
            r.digest.ttl_ms.store(grant.ttl_ms, Relaxed);
        }
        let mut gate = None;
        for _ in 0..8 {
            if let Some(e) = local.get(&r.key).filter(|e| fresh(e)) {
                return self.reply(&crate::pack::used(&app, e), Source::Local).await;
            }
            // What a replica returns now may be too old to be kept.
            let Some(behind) = self.behind_ms().filter(|b| *b < grant.ttl_ms) else { break };
            if !may_fill || local.skipped(r.key, now_ms()) {
                break;
            }
            let flight = match local.flights.join(r.key, app.cfg.cache.max_same_query) {
                Join::Leader(f) => f,
                Join::Follower(w) => {
                    gate = Some(w.gate);
                    if r.digest.rarely_cacheable() {
                        break; // waiting would most likely be for nothing
                    }
                    match tokio::time::timeout_at(deadline.into(), wait(w.rx)).await {
                        Ok(Outcome::Done(e))
                            if e.s.created > floor && changes.check_entry(&e, tables, mins).is_ok() =>
                        {
                            return self.reply(&e, Source::Waited).await;
                        }
                        Ok(Outcome::Error(b)) => {
                            self.served(r.digest, Source::Waited, b.len(), 0);
                            self.client.send(&b).await?;
                            return Ok(());
                        }
                        // Started before this session's own write, or not finished: try again.
                        Ok(Outcome::Done(_) | Outcome::Abandoned | Outcome::Pending) => continue,
                        Ok(Outcome::NotShareable) | Err(_) => break,
                    }
                }
            };
            // Someone may have finished between the lookup and joining.
            if let Some(e) = local.get(&r.key).filter(|e| fresh(e)) {
                flight.finish(Outcome::Done(e.clone()));
                return self.reply(&e, Source::Local).await;
            }
            let spec = Arc::new(Spec {
                ctx: self.about(),
                cmd: r.cmd.exact(),
                digest: r.digest.clone(),
                tables: r.plan.tables.clone(),
                directive: r.directive,
                mins: r.plan.mins.clone(),
            });
            let early = local.evictions.early(r.key);
            let good = |s: &Stored| young(s) && current(changes.check(s, tables, mins));
            let lease = match app.acquire(r.key, r.digest, good, grant.ttl_ms, Some(deadline)).await {
                Acquired::Hit(s) => {
                    let e = Entry::new(r.key, s, spec);
                    insert(&app, e.clone(), grant.prefetch);
                    flight.finish(Outcome::Done(e.clone()));
                    add(&app.reg.t().early_shared, early as u64);
                    return self.reply(&e, Source::Shared).await;
                }
                Acquired::Run(l) => l,
                Acquired::Busy => None,
            };
            inc(&r.digest.c.miss);
            inc(&app.reg.t().miss);
            add(&app.reg.t().early_miss, early as u64);
            let why = old.lock().take();
            self.count_old(r.digest, tables, why);
            // Those who want the same result meanwhile wait for this one.
            if !self.enter_database(r.frame, Some(r.digest), r.since).await? {
                return Ok(());
            }
            let started = now_ms();
            let created = started - behind;
            let from = (created, changes.position(created, behind));
            // Shared between the callback for oversized results and the normal end.
            let mut hold = Some((flight, lease));
            let mut too_large = || {
                local.skip.insert(r.key, now_ms() + grant.ttl_ms.max(10_000));
                inc(&app.reg.t().too_large);
                r.digest.not_cacheable.fetch_add(1, Relaxed);
                if let Some((f, _)) = hold.take() {
                    f.finish(Outcome::NotShareable);
                }
            };
            let hash = self.app.reg.sampled(r.digest, r.key);
            let want = Want { keep: app.cfg.cache.max_result.0 as usize, hash, too_large: Some(&mut too_large) };
            let x = exchange(&mut self.back.c, Some(&mut self.client), r.frame, Expect::Result, self.back.caps, want)
                .await?;
            self.after(&x);
            self.ran(r.digest, &x);
            if hash && x.error.is_none() {
                app.reg.sample(r.digest, r.key, Some(x.hash));
            }
            if let Some((flight, lease)) = hold {
                match (storable(&x, from, grant.ttl_ms, started), x.error, x.wire) {
                    (Some(s), ..) => {
                        r.digest.not_cacheable.store(0, Relaxed);
                        let e = Entry::new(r.key, s, spec);
                        insert(&app, e.clone(), grant.prefetch);
                        flight.finish(Outcome::Done(e.clone()));
                        if let Some(l) = lease {
                            l.store(e.s.clone(), e.spec.clone());
                        }
                    }
                    // Too long for this user, and nobody else can wait for it: the others would run into the same limit.
                    (None, Some(3024 | 1969), Some(w)) if self.back.limit_ms > 0 && alone => {
                        flight.finish(Outcome::Error(w));
                    }
                    // Interrupted by KILL or a time limit: says nothing about the query itself.
                    (None, Some(1317 | 3024 | 1969 | 1927), _) => flight.finish(Outcome::Abandoned),
                    (None, Some(_), Some(w)) => flight.finish(Outcome::Error(w)),
                    _ => {
                        local.skip.insert(r.key, now_ms() + grant.ttl_ms);
                        r.digest.not_cacheable.fetch_add(1, Relaxed);
                        flight.finish(Outcome::NotShareable);
                    }
                }
            }
            if x.client_lost {
                bail!("client connection lost");
            }
            return Ok(());
        }
        inc(&r.digest.c.miss);
        inc(&app.reg.t().miss);
        // Clients that waited together must not all start at the same moment. The time limit is for the case that
        // those before us are held up by slow readers.
        let _turn = match gate {
            Some(g) => tokio::time::timeout(Duration::from_secs(5), g.acquire_owned()).await.ok(),
            None => None,
        };
        self.direct(r.frame, r.key, r.digest, r.since).await
    }
}

fn first16(h: blake3::Hasher) -> u128 {
    u128::from_be_bytes(h.finalize().as_bytes()[..16].try_into().unwrap())
}

/// Hash the statement text without comments and outer white space.
fn canon(h: &mut blake3::Hasher, q: &[u8], sc: &Scan) {
    let last = sc.canon.len().wrapping_sub(1);
    for (i, &(a, b)) in sc.canon.iter().enumerate() {
        let mut s = &q[a as usize..b as usize];
        if i == 0 {
            s = s.trim_ascii_start();
        }
        if i == last {
            s = s.trim_ascii_end();
        }
        h.update(s);
    }
}
