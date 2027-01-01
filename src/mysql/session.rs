//! One client connection and its server connection.

use super::auth::{Login, Verdict, relay};
use super::backend::{BackConn, Exec, ServerInfo, Want, can_replay, effective, exchange, rerun, rows};
use super::packed::Method;
use super::warnings::{self, Last};
use super::wire::{self, Conn, Expect, Io, answer, cap, error, frame, len3, parse_error, payload, put_nul, status};
use crate::app::{App, Handle, Msg, Open};
use crate::cache::{Cmd, Ctx, Entry, exact};
use crate::elsewhere;
use crate::limiter::Work;
use crate::net::{Peer, Sock, proxy_header};
use crate::policy::{No, RunLimit, qualify};
use crate::query::{self, Core, Fault, Member, Placed, Protocol, Refusal, enter_database, first16};
use crate::sql::{self, Block, Boundary, Directive, Effect, Kind, SetVar};
use crate::stats::{Client, Digest, Doing, inc, now_ms};
use crate::tenants::Refused;
use crate::topology::Server;
use anyhow::{Context, Result, bail};
use bytes::{BufMut, Bytes, BytesMut};
use std::collections::HashMap;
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

struct Session {
    q: Core,
    port: Arc<Port>,
    client: Conn,
    back: BackConn,
    doing: Client,
    login: Login,
    peer: Peer,
    /// Whose privileges the session has: with the PROXY protocol, the same name can be different accounts.
    account: String,
    charset: u16,
    /// Last server status seen: transaction and autocommit state.
    status: u16,
    set_log: Vec<SetVar>,
    stmts: HashMap<u32, Stmt>,
    last_stmt: u32,
    /// Description of this state; made when it is needed.
    about: Option<Arc<Ctx>>,
    /// The last statement of the client.
    last: Last,
    /// The server has warnings or an error of it, which the client may ask for.
    noted: bool,
    jobs: mpsc::Receiver<Msg>,
    /// Connected to read from replicas.
    reads: bool,
    /// To be closed as soon as the client can be expected to cope with it.
    leaving: bool,
    /// It is older than `connection_max_age`.
    aged: bool,
    _at: Placed,
    _member: Member,
}

/// Character sets in which a second byte can look like a quote or backslash.
fn unsafe_charset(id: u16) -> bool {
    matches!(id, 1 | 84 | 13 | 88 | 28 | 87 | 95 | 96 | 248..=250)
}
fn unsafe_charset_name(s: &str) -> bool {
    let s = s.to_lowercase();
    ["gbk", "sjis", "cp932", "big5", "gb18030"].iter().any(|c| s.contains(c))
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
    pub fn only(&self) -> Option<&Arc<App>> {
        self.groups.first().filter(|a| self.groups.len() == 1 && a.cfg.users.is_empty())
    }
    pub fn group_of(&self, user: &str) -> Option<&Arc<App>> {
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
                tracing::warn!(server = s.address, "{e:#}");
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
            let (app, reads) = (s.q.app.clone(), port.reads);
            let cut = Arc::new(Notify::new());
            let open = Open {
                id: s.back.id,
                server: s.back.server.clone(),
                user: s.login.user.clone().into(),
                reads,
                to: s.q.handle.jobs.clone(),
                handle: s.q.handle.clone(),
                wrong_since: AtomicU64::new(0),
                told: AtomicBool::new(false),
                since: Instant::now(),
                aged: AtomicBool::new(false),
                cut: cut.clone(),
            };
            crate::log::session(&app.cfg.cluster, &s.login.user, id);
            app.conn_ids.insert(id, open);
            // The servers may have changed during the login.
            s.leaving = app.conn_ids.get(&id).is_some_and(|o| !app.right_server(&o));
            if app.suspended(&s.login.user) {
                cut.notify_one();
            }
            let r = tokio::select! {
                // First, so that a suspended user gets no further answer.
                biased;
                _ = cut.notified() => Err(anyhow::anyhow!("the server is gone")),
                r = s.serve() => r,
            };
            app.conn_ids.remove(&id);
            s.q.unregister();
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
        | if common.tls.load().is_some() { cap::SSL } else { 0 }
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
        let acc = common.tls.load_full().context("client asked for TLS, which is off")?;
        let Io::Plain(s) = std::mem::replace(&mut client.io, Io::Gone) else { bail!("already encrypted") };
        client.io = Io::Server(Box::new(acc.tls.accept(s).await.context("TLS with the client")?));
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
    let joined = app.changes.joining(&login.user);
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
    back.joined = joined;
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
    let handle = Handle { idle_since: AtomicU64::new(0), keeps: AtomicBool::new(false), jobs: tx };
    let mut s = Session {
        q: Core::new(app.clone(), back.server.clone(), login.user.clone(), login.db.clone(), seat, id, handle),
        port: port.clone(),
        client,
        back,
        doing: Client::new(app.clone()),
        peer,
        account,
        charset: login.charset,
        login,
        status: 0,
        set_log: vec![],
        stmts: HashMap::new(),
        last_stmt: 0,
        about: None,
        last: Last::Real,
        noted: false,
        jobs,
        reads,
        leaving: false,
        aged: false,
        _at: at,
        _member: member,
    };
    s.set_status(ok_status(&ok));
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

impl Session {
    /// Since 8.0.24, MySQL tells clients why it closes a connection that was idle, and its clients look for that.
    fn hears_goodbye(&self) -> bool {
        let info = self.back.server.info.load();
        let Some(v) = info.as_ref().map(|i| i.version.as_str()).filter(|v| !v.contains("MariaDB")) else {
            return false;
        };
        let mut n = v.split(|c: char| !c.is_ascii_digit()).map(|n| n.parse::<u32>().unwrap_or(0));
        (n.next(), n.next(), n.next()) >= (Some(8), Some(0), Some(24))
    }

    async fn serve(&mut self) -> Result<()> {
        loop {
            let open = self.q.open || self.q.locked;
            self.doing.now(if open { Doing::InTransaction } else { Doing::Idle });
            let leaving = self.leaving || self.aged && !self.q.keeps();
            if leaving && !self.q.open && !self.q.locked && self.client.rbuf.is_empty() {
                let ending = &self.q.app.common.ending;
                ending.left(self.q.finishing);
                let why = match (ending.stopping(), self.leaving) {
                    (true, _) => "FunCache is stopping",
                    (_, true) => "the servers have changed",
                    _ => "of its age (connection_max_age of FunCache)",
                };
                if (ending.stopping() || !self.leaving) && self.hears_goodbye() {
                    let why = format!("The client was disconnected by the server because {why}");
                    self.client.send(&error(0, 4031, "HY000", &why)).await?;
                }
                return Err(anyhow::anyhow!("{why}"));
            }
            let idle = self.q.registered && !self.q.open && !self.q.locked && !self.noted;
            self.q.handle.idle_since.store(if idle { now_ms() } else { 0 }, Relaxed);
            self.q.handle.keeps.store(self.q.keeps(), Relaxed);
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
                    let job = match msg {
                        Msg::Refresh(j) => j,
                        Msg::Aged => {
                            self.aged = true;
                            continue;
                        }
                        Msg::Leave(at) => {
                            self.leaving = true;
                            self.q.asked(at);
                            continue;
                        }
                    };
                    self.q.handle.idle_since.store(0, Relaxed);
                    if self.lost_rights() {
                        self.rekey();
                    }
                    if let Some(behind) = self.q.behind_ms().filter(|_| job.spec.ctx.id == self.q.ctx && idle) {
                        // On error the connection is in an unknown state, so the session ends.
                        self.back.limit_time(self.q.app.db_timeout(&self.q.seat.0, Some(&job.spec.digest))).await?;
                        let mut x = rerun(&mut self.back, &job.spec, &job.cmd, self.q.app.cfg.cache.max_result.0 as usize, self.q.app.cfg.cache.with_warnings).await?;
                        if self.last.real() {
                            // Nothing was noted, but now the server knows this query.
                            self.last = Last::Clean;
                        }
                        x.behind_ms = behind;
                        let _ = job.reply.send(x);
                    }
                    continue;
                }
            };
            self.q.handle.idle_since.store(0, Relaxed);
            let Some(f) = f else { return Ok(()) };
            self.doing.now(Doing::Active);
            let start = self.q.app.cfg.stats.timing.then(Instant::now);
            let p = payload(&f);
            let Some(&c) = p.first() else { bail!("empty command") };
            // Before a key is computed: rules decide who shares results, which is part of the key.
            if self.lost_rights() || self.q.app.policy.load().generation != self.q.generation {
                self.rekey();
            }
            let r = match c {
                0x01 => return Ok(()),
                0x02 => self.init_db(&f, &p).await,
                0x03 => self.query(f, p).await,
                0x04 | 0x1c => self.pass(&f, Expect::Rows).await.map(drop),
                0x09 => self.pass(&f, Expect::One).await.map(drop),
                0x0c => self.kill(&f, &p).await,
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
            if let (Some(source), Some(start)) = (self.q.source.take(), start) {
                self.q.app.reg.t().times.of(source).record(start.elapsed().as_micros() as u64);
            }
        }
    }

    /// Send a command to the server and its response to the client.
    async fn pass(&mut self, f: &[u8], e: Expect) -> Result<Exec> {
        self.pass_with(f, e, Want::default()).await
    }
    async fn pass_with(&mut self, f: &[u8], e: Expect, w: Want<'_>) -> Result<Exec> {
        let learn = w.keep > 0 && self.q.app.cfg.cache.with_warnings;
        // COM_PING and COM_STATISTICS are no statements.
        let counts = !matches!(f.get(4), Some(0x0e | 0x09));
        if counts {
            self.last = Last::Real;
        }
        let mut x = exchange(&mut self.back.c, Some(&mut self.client), f, e, self.back.caps, w).await?;
        if counts {
            self.noted = x.warnings > 0 || x.error.is_some();
        }
        if learn {
            warnings::learn(&mut self.back, &mut x).await?;
        }
        self.after(&x);
        Ok(x)
    }

    /// Before a statement that asks about the one before, which the server does not know if it was answered from the
    /// cache. True: answered.
    async fn recall(&mut self, d: &Digest, text: bool) -> Result<bool> {
        if self.last.real() || !warnings::asks(&d.text) {
            return Ok(false);
        }
        let app = self.q.app.clone();
        let w = match std::mem::take(&mut self.last) {
            Last::Warned(w) => w,
            _ => {
                // MariaDB forgets its warnings only for a statement that reads from something.
                let none = frame(0, b"\x03DO EXISTS(SELECT 1 FROM (SELECT 1) a)");
                exchange(&mut self.back.c, None, &none, Expect::Result, self.back.caps, Want::default()).await?;
                return Ok(false);
            }
        };
        let known = app.told.get(&w.key).filter(|t| t.created == w.created);
        if let Some(t) = known.filter(|_| text && warnings::plain(&d.text)) {
            self.q.count(d, Err(No::Block(Block::NotSelect)));
            self.client.send(&t.wire_for(self.status)).await?;
            self.last = Last::Warned(w);
            return Ok(true);
        }
        // Run it again, so that the server knows.
        let x = rerun(&mut self.back, &w.spec, &w.cmd, app.cfg.cache.max_result.0 as usize, true).await?;
        app.reg.backend(&w.spec.digest, x.us, x.bytes, x.error.is_some());
        self.after(&x);
        self.noted = true;
        if let Some(t) = x.told {
            app.told.insert(w.key, Arc::new(t.of(w.created)));
        }
        Ok(false)
    }

    /// Follow the transaction state after a response.
    fn after(&mut self, x: &Exec) {
        // An error can end a transaction (deadlock) without saying so. Until the next status arrives the
        // proxy assumes the transaction is still open, which only means less caching.
        if let Some(s) = x.status {
            self.set_status(s & !status::SESSION_CHANGED);
        }
    }
    fn set_status(&mut self, s: u16) {
        self.status = s;
        self.q.transaction(s & status::IN_TRANS != 0, s & status::AUTOCOMMIT != 0);
    }

    /// Take note of what successful statements did to the session.
    fn apply(&mut self, effects: Vec<Effect>, x: &Exec) {
        let failed = x.error.is_some();
        let many = effects.len() > 1;
        let mut changed = false;
        for e in effects {
            if let Effect::Write(_) = e {
                // Also after errors: part of the work may have been done.
                self.tables_of(&e).into_iter().for_each(|t| self.q.wrote(t));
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
                self.q.opaque = true;
                continue;
            }
            match e {
                Effect::Set { vars, opaque, hint } => {
                    if let Some(h) = hint {
                        self.q.set_hint(h);
                    }
                    self.q.opaque |= opaque;
                    if opaque
                        || vars
                            .iter()
                            .any(|v| v.name.contains("max_execution_time") || v.name.contains("max_statement_time"))
                    {
                        // Set ours again before the next query.
                        (self.back.limit, self.back.quiet) = Default::default();
                    }
                    for v in vars {
                        self.q.opaque |= unsafe_charset_name(&v.sql);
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
                            self.q.opaque = true;
                        } else {
                            self.set_log.push(v);
                        }
                        changed = true;
                    }
                }
                Effect::Use(db) => {
                    self.q.db = db;
                    changed = true;
                }
                Effect::Opaque => {
                    // CALL and EXECUTE can set variables, create temporary tables and write anywhere.
                    self.q.opaque = true;
                    self.q.wrote(None);
                }
                Effect::TempTable(t) => drop(self.q.temp.insert(t)),
                Effect::LockTables => self.q.locked = true,
                Effect::UnlockTables => self.q.locked = false,
                Effect::Kill(_) | Effect::None | Effect::Write(_) => {}
            }
        }
        if changed {
            self.rekey();
        }
    }

    /// May this session have more privileges than a new one, since just now?
    fn lost_rights(&mut self) -> bool {
        let c = &self.q.app.changes;
        let n = c.lost();
        if n == self.q.lost {
            return false;
        }
        self.q.lost = n;
        let new = self.q.outdated.is_none() && c.outdated(&self.q.user, &self.back.joined);
        if new {
            self.q.outdated = Some(self.back.joined.period);
        }
        new
    }

    /// Recompute everything derived from session state and rules.
    fn rekey(&mut self) {
        // Sorted, so that sessions that made the same settings in a different order share results. Entries of
        // one variable keep their order; character set names come first because they imply other settings.
        let place = |v: &SetVar| if v.name == "names" || sql::AROUND_NAMES.contains(&v.name.as_str()) { 0 } else { 1 };
        self.set_log.sort_by(|a, b| match (place(a), place(b)) {
            (0, 0) => std::cmp::Ordering::Equal,
            (1, 1) => a.name.cmp(&b.name),
            (x, y) => x.cmp(&y),
        });
        self.about = None;
        self.q.rekey(&self.account, self.reads, |put| {
            put(&self.charset.to_le_bytes());
            put(&(self.back.caps & cap::IN_KEY).to_le_bytes());
            for s in &self.set_log {
                put(s.sql.as_bytes());
            }
        });
    }

    /// After a reset of the session or another login.
    fn clear_state(&mut self) {
        (self.back.limit, self.back.quiet) = Default::default();
        self.set_log.clear();
        self.stmts.clear();
        self.q.clear();
    }

    async fn init_db(&mut self, f: &Bytes, p: &Bytes) -> Result<()> {
        let x = self.pass(f, Expect::Result).await?;
        if x.error.is_none() {
            self.q.db = String::from_utf8_lossy(&p[1..]).into_owned();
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
        let here = |a: &Arc<App>| Arc::ptr_eq(a, &self.q.app);
        if self.port.only().is_none() && !self.port.group_of(&l.user).is_some_and(here) {
            self.client.send(&stranger(f[3].wrapping_add(1), &l.user)).await?;
            bail!("user of another server group");
        }
        self.q.unregister();
        let joined = self.q.app.changes.joining(&l.user);
        self.back.c.command(&frame(0, &l.change_user(&self.peer.to_string()))).await?;
        let r = self.back.c.packet().await?;
        let mut seq = f[3];
        match relay(
            &mut self.client,
            &mut seq,
            &mut self.back.c,
            r,
            &self.q.app.common.rsa,
            &l.user,
            self.q.app.cfg.backend.cleartext_logins,
        )
        .await?
        {
            Verdict::Ok(ok) => {
                self.q.seat = match self.q.app.seat(&l.user) {
                    Ok(s) => s,
                    Err(why) => {
                        self.client.send(&refused(&self.q.app, why, seq.wrapping_add(1), &l.user)).await?;
                        bail!("user refused");
                    }
                };
                self.account = account(&self.q.app, &mut self.back, &l, self.peer).await?;
                if let Some(o) = self.q.app.conn_ids.get(&self.q.id) {
                    *o.user.lock() = l.user.clone();
                }
                let ok = strip_ok(&ok, self.back.caps);
                self.client.send_packet(seq.wrapping_add(1), &ok).await?;
                self.q.db = l.db.clone();
                self.charset = l.charset;
                self.back.user = l.user.clone();
                self.back.joined = joined;
                (self.q.lost, self.q.outdated) = (0, None);
                self.q.user = l.user.clone();
                self.login = l;
                self.q.forget_writes();
                self.clear_state();
                self.set_status(ok_status(&ok));
                self.rekey();
                Ok(())
            }
            Verdict::Denied(e) => {
                inc(&self.q.app.reg.t().auth_failed);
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
        let d = self.q.app.reg.digest(&q, &sc);
        if let Some(s) = sc.without_hints(&p) {
            f = frame(0, &s);
            p = s.into();
        }
        if (d.shape.kind != Kind::Select || d.shape.block.is_some()) && self.recall(&d, true).await? {
            return Ok(());
        }
        if d.shape.kind == Kind::Select && d.shape.block != Some(Block::MultiStatement) {
            let mut h = self.q.keyer.clone();
            h.update(b"Q");
            sc.canon(&mut h, &q);
            let key = first16(h);
            return query::select(self, &f, key, &d, sc.directive, Cmd::Query(p.slice(1..))).await;
        }
        if query::blocked(self, &f, &d).await? {
            return Ok(());
        }
        self.q.count(&d, Err(No::Block(d.shape.block.unwrap_or(Block::NotSelect))));
        let fx = sql::effects(&q, &sc);
        if let [Effect::Kill(n)] = fx[..] {
            // Clients know the proxy's connection id, the server its own.
            if let Some(real) = self.real_id(n).await {
                let s = String::from_utf8_lossy(&p).replace(&n.to_string(), &real.to_string());
                f = frame(0, s.as_bytes());
            }
        }
        let begins = sql::begins(&q, &sc);
        self.write(&f, Some(d), fx, begins).await
    }

    async fn real_id(&self, n: u64) -> Option<u32> {
        let n = u32::try_from(n).ok().filter(|n| *n >= elsewhere::FIRST)?;
        elsewhere::real_id(&self.q.app, &self.back.server, n).await
    }
    /// The command for it, of old clients and of PHP.
    async fn kill(&mut self, f: &Bytes, p: &Bytes) -> Result<()> {
        let n = p.get(1..5).map_or(0, |b| u32::from_le_bytes(b.try_into().unwrap()));
        let f = match self.real_id(n.into()).await {
            Some(real) => frame(0, &[&p[..1], &real.to_le_bytes()].concat()),
            None => f.clone(),
        };
        self.pass(&f, Expect::Result).await.map(drop)
    }

    /// Anything but SELECT. SET, COMMIT, KILL and the like never wait.
    async fn write(&mut self, f: &Bytes, d: Option<Arc<Digest>>, fx: Vec<Effect>, wait: bool) -> Result<()> {
        if wait || fx.iter().any(|e| matches!(e, Effect::Write(_) | Effect::TempTable(_) | Effect::Opaque)) {
            if let Some(d) = &d {
                self.q.wait_for_units(d).await;
            }
            if !enter_database(self, f, d.as_deref(), Instant::now()).await? {
                return Ok(());
            }
        }
        let plain = !fx.is_empty() && fx.iter().all(|e| matches!(e, Effect::Write(_)));
        let tables = fx.iter().flat_map(|e| self.tables_of(e)).collect();
        let done = self.q.writes(tables, plain);
        let finished = done.as_ref().map(|f| f as &(dyn Fn() + Send + Sync));
        let bound = d.as_ref().filter(|_| self.q.app.mirror.load().is_some()).and_then(|d| sql::boundary(&d.text));
        if let (Some(t), Some(d)) = (&mut self.q.mirrored, &d) {
            t.end = match bound {
                Some(Boundary::Commit) => Some((d.clone(), false)),
                Some(Boundary::Rollback) => Some((d.clone(), true)),
                _ => None,
            };
        }
        let x = self.pass_with(f, answer(f), Want { finished, ..Default::default() }).await?;
        if let Some(d) = d {
            let fault = self.fault(&x);
            self.q.ran(&d, &x, fault);
            if let Some(b) = bound.filter(|_| x.error.is_none()) {
                self.mirror_boundary(b, d);
            }
        }
        self.apply(fx, &x);
        self.q.written();
        Ok(())
    }
    /// A transaction starts or ends in the mirror as well.
    fn mirror_boundary(&mut self, b: Boundary, d: Arc<Digest>) {
        if let Boundary::Level(l, session) = b {
            self.q.levels[session as usize] = Some(l);
            return;
        }
        // BEGIN ends an open one.
        self.q.mirrored = None;
        let (d, snapshot) = match b {
            Boundary::Begin { snapshot } => (Some(d), snapshot),
            // AND CHAIN
            _ => (None, false),
        };
        if self.q.open {
            let ctx = self.about();
            self.q.mirrored = self.q.start_there(ctx, d, snapshot);
        }
    }
    /// Which tables this writes to; None = any.
    fn tables_of(&self, e: &Effect) -> Vec<Option<String>> {
        match e {
            Effect::Write(Some(v)) => v.iter().map(|t| Some(qualify(t, &self.q.db))).collect(),
            Effect::Write(None) | Effect::Opaque => vec![None],
            _ => vec![],
        }
    }

    async fn prepare(&mut self, f: &Bytes, p: Bytes) -> Result<()> {
        let sql = p.slice(1..);
        let sc = sql::scan(&sql, self.status & status::NO_BACKSLASH_ESCAPES != 0);
        let sent = sc.without_hints(&p).map(Bytes::from);
        if !self.last.real() {
            let d = self.q.app.reg.digest(&sql, &sc);
            self.recall(&d, false).await?;
        }
        let x = match &sent {
            Some(s) => self.pass(&frame(0, s), Expect::Prepare).await?,
            None => self.pass(f, Expect::Prepare).await?,
        };
        self.q.charge(Work::Pass, x.bytes);
        if let Some((id, params)) = x.stmt.filter(|_| x.error.is_none()) {
            let digest = self.q.app.reg.digest(&sql, &sc);
            let mut h = blake3::Hasher::new();
            sc.canon(&mut h, &sql);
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
        let (d, dir, fx) = (st.digest.clone(), st.directive, st.effects.clone());
        if let (Kind::Select, Some(exec)) = (d.shape.kind, exec) {
            let mut h = self.q.keyer.clone();
            h.update(b"S");
            h.update(&st.canon);
            h.update(&exec);
            let sql = st.sql.clone();
            if d.shape.block.is_some() {
                self.recall(&d, false).await?;
            }
            return query::select(self, &f, first16(h), &d, dir, Cmd::Stmt { sql, exec }).await;
        }
        self.recall(&d, false).await?;
        if query::blocked(self, &f, &d).await? {
            return Ok(());
        }
        self.q.count(&d, Err(No::Block(d.shape.block.unwrap_or(Block::NotSelect))));
        self.write(&f, Some(d), fx, false).await
    }
}

impl Protocol for Session {
    fn q(&mut self) -> &mut Core {
        &mut self.q
    }
    fn fit(&self) -> bool {
        !unsafe_charset(self.charset)
    }
    fn whole(f: &Bytes) -> bool {
        len3(f) != 0xff_ffff
    }
    fn about(&mut self) -> Arc<Ctx> {
        let new = || {
            self.q.app.ctxs.get(Ctx {
                id: self.q.ctx,
                user: self.login.user.clone(),
                db: self.q.db.clone(),
                charset: self.charset,
                caps: self.back.caps,
                set_log: self.set_log.iter().map(|s| s.sql.clone()).collect(),
                replayable: can_replay(self.charset),
                stats: self.q.app.reg.stripes.clone(),
                tenant: self.q.seat.0.clone(),
            })
        };
        self.about.get_or_insert_with(new).clone()
    }
    fn fault(&self, x: &Exec) -> Option<Fault> {
        x.error.map(|e| match e {
            3024 | 1969 if self.back.limit.ms > 0 => Fault::TimeLimit,
            1317 | 3024 | 1969 | 1927 => Fault::Interrupted,
            _ => Fault::Other,
        })
    }
    async fn limit_time(&mut self, limit: RunLimit) -> Result<()> {
        self.back.limit_time(limit).await
    }
    async fn only_changes(&mut self) -> Result<()> {
        self.back.only_changes().await
    }
    async fn client_input(&mut self) -> std::io::Result<usize> {
        self.client.fill().await
    }
    async fn run(&mut self, f: &Bytes, w: Want<'_>) -> Result<Exec> {
        self.pass_with(f, Expect::Result, w).await
    }
    async fn send(&mut self, b: &Bytes) -> Result<()> {
        // The server does not know of this error. Better no warnings than those of another statement.
        self.last = Last::Clean;
        Ok(self.client.send(b).await?)
    }
    async fn send_entry(&mut self, e: &Entry) -> Result<()> {
        (self.last, self.noted) = (Last::of(e), false);
        Ok(self.client.send(&e.wire_for(self.status)).await?)
    }
    async fn refuse(&mut self, f: &Bytes, no: Refusal, why: &str) -> Result<()> {
        self.last = Last::Clean;
        let code = if let Refusal::Blocked = no { 1148 } else { 1226 };
        Ok(self.client.send(&error(f[3].wrapping_add(1), code, "42000", why)).await?)
    }
}
