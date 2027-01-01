//! Connections to the MySQL server: connecting, idle pool, running queries.

use super::auth::{self, Login, NO_PLUGIN};
use super::packed::Method;
use super::wire::{Conn, Expect, Io, Refused, Scanner, cap, frame, get_lenenc, get_nul, parse_error};
use crate::cache::{Cmd, Ctx, Spec};
use crate::config::{self, BackendTls};
use crate::invalidate::Joined;
use crate::live::Live;
use crate::net::{self, Peer, Sock};
use crate::policy::RunLimit;
use crate::topology::{Busy, Opened, Server, Topology};
use anyhow::{Context, Result, anyhow, bail};
use arc_swap::ArcSwapOption;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpSocket, TcpStream, UnixStream};

/// For a helpful message.
static PORTS_USED: AtomicBool = AtomicBool::new(false);

/// Choose the port when the destination is known. Otherwise a port could be used for one connection only, whatever
/// its destination.
fn port_when_connecting(s: &TcpSocket) {
    #[cfg(target_os = "linux")]
    unsafe {
        use std::os::fd::AsRawFd;
        let (on, level, name): (libc::c_int, _, _) = (1, libc::SOL_IP, libc::IP_BIND_ADDRESS_NO_PORT);
        libc::setsockopt(s.as_raw_fd(), level, name, (&raw const on).cast(), size_of::<libc::c_int>() as u32);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = s;
}

/// What the server says about itself before login.
#[derive(Clone, Debug, PartialEq)]
pub struct ServerInfo {
    pub version: String,
    pub caps: u32,
    pub charset: u8,
    pub plugin: String,
}

pub struct BackConn {
    pub c: Conn,
    /// Connection id on the server.
    pub id: u32,
    /// Negotiated flags; fixed for the life of the connection.
    pub caps: u32,
    pub user: String,
    pub server: Arc<Server>,
    /// The longest run time that we have set for this session. The default = what the client or the server has set.
    pub limit: RunLimit,
    /// Does not report the current database. See `only_changes`.
    pub quiet: bool,
    /// When the server has read the privileges of the user.
    pub joined: Joined,
    /// The client that the server knows about, with the PROXY protocol.
    from: Option<IpAddr>,
    /// To be used once the login is complete.
    pack: Option<Method>,
    _open: Opened,
}

struct Idle {
    b: BackConn,
    since: Instant,
}

pub struct Backend {
    pub cfg: Live<config::Backend>,
    pool_cfg: Live<config::Pool>,
    tls: ArcSwapOption<tokio_rustls::TlsConnector>,
    pub servers: Arc<Topology>,
    idle: Mutex<Vec<Idle>>,
    pub connects: AtomicU64,
    next_source: AtomicU64,
    /// MongoDB: servers that don't want TLS, and until when to remember that.
    pub plain: dashmap::DashMap<String, u64>,
}

impl Backend {
    pub fn new(all: &config::Config) -> Result<Self> {
        let (cfg, pool) = (&all.backend, &all.pool);
        let tls = Self::check(cfg)?;
        let servers = Arc::new(Topology::new(all));
        Ok(Backend {
            plain: Default::default(),
            cfg: Live::new(cfg.clone()),
            pool_cfg: Live::new(pool.clone()),
            tls: ArcSwapOption::new(tls),
            servers,
            idle: Mutex::new(vec![]),
            connects: AtomicU64::new(0),
            next_source: AtomicU64::new(0),
        })
    }

    /// Can these settings be used? Returns what makes TLS connections.
    pub fn check(cfg: &config::Backend) -> Result<Option<Arc<tokio_rustls::TlsConnector>>> {
        let tls = (cfg.tls != BackendTls::Disabled).then(|| super::tls::connector(cfg)).transpose()?;
        for a in cfg.address.0.iter().filter(|a| !net::is_path(a)) {
            a.rsplit_once(':').with_context(|| format!("backend.address: use host:port, not {a:?}"))?;
            anyhow::ensure!(
                tls.is_none() || crate::topology::name_of(a).is_some(),
                "backend.address: bad host name in {a}"
            );
        }
        Ok(tls.map(Arc::new))
    }
    /// Other settings for new connections. `tls` is from `check`.
    pub fn apply(self: &Arc<Self>, all: &config::Config, tls: Option<Arc<tokio_rustls::TlsConnector>>) {
        self.tls.store(tls);
        self.cfg.set(all.backend.clone());
        self.pool_cfg.set(all.pool.clone());
        self.servers.apply(self, all);
    }
    /// The file with the certificate of the authority has changed.
    pub fn read_ca(&self) -> Result<()> {
        self.tls.store(Self::check(&self.cfg)?);
        Ok(())
    }

    /// TLS on an open connection, checked as configured.
    pub async fn encrypt(&self, s: &Server, c: &mut Conn) -> Result<()> {
        let conn = self.tls.load_full().context("TLS is off")?;
        let name = s.name.clone().context("bad host name")?;
        let Io::Plain(tcp) = std::mem::replace(&mut c.io, Io::Gone) else { bail!("already encrypted") };
        c.io = Io::Client(Box::new(conn.connect(name, tcp).await.context("TLS to the server")?));
        Ok(())
    }

    /// Server description, connecting once to learn it if needed.
    pub async fn info(&self, s: &Server) -> Result<Arc<ServerInfo>> {
        if let Some(i) = s.info.load_full() {
            return Ok(i);
        }
        self.greet(s, Peer(None)).await?;
        s.info.load_full().context("no server information")
    }

    /// How old the data on a server can be. None = unknown.
    pub fn behind_ms(&self, s: &Arc<Server>) -> Option<u64> {
        let primary = || self.servers.view.borrow().primary.as_ref().is_some_and(|p| Arc::ptr_eq(p, s));
        if !self.servers.monitored() || primary() { Some(0) } else { s.behind_ms() }
    }

    /// The server for a new session.
    pub async fn choose(&self, reads: bool, fallback: config::NoReplica, not: &[Arc<Server>]) -> Result<Arc<Server>> {
        if reads {
            if let Some(s) = self.servers.replica(not) {
                return Ok(s);
            }
            anyhow::ensure!(fallback == config::NoReplica::Primary, "no usable replica");
        }
        self.servers.primary(self.cfg.connect_timeout.get()).await
    }

    /// Connect, from the local addresses in turn. Each has at most 64,000 ports for one server.
    pub async fn dial(&self, to: &str) -> std::io::Result<Sock> {
        if net::is_path(to) {
            return UnixStream::connect(to).await.map(Sock::Unix);
        }
        self.dial_tcp(to).await.map(Sock::from)
    }
    async fn dial_tcp(&self, to: &str) -> std::io::Result<TcpStream> {
        use std::io::{Error, ErrorKind};
        let used = |e: Error| {
            PORTS_USED.fetch_or(e.kind() == ErrorKind::AddrNotAvailable, Relaxed);
            e
        };
        if self.cfg.source.is_empty() {
            return TcpStream::connect(to).await.map_err(used);
        }
        let mut last = Error::new(ErrorKind::AddrNotAvailable, "no address of the same kind in backend.source");
        for a in tokio::net::lookup_host(to).await? {
            let from: Vec<_> = self.cfg.source.iter().filter(|f| f.is_ipv4() == a.is_ipv4()).collect();
            if from.is_empty() {
                continue;
            }
            let from = *from[self.next_source.fetch_add(1, Relaxed) as usize % from.len()];
            let s = if a.is_ipv4() { TcpSocket::new_v4()? } else { TcpSocket::new_v6()? };
            port_when_connecting(&s);
            s.bind((from, 0).into())?;
            match s.connect(a).await {
                Ok(s) => return Ok(s),
                Err(e) => last = used(e),
            }
        }
        Err(last)
    }

    /// Returns the first packet, too.
    async fn reach(&self, s: &Server, client: Peer) -> Result<(Conn, u8, Bytes)> {
        let t = self.cfg.connect_timeout.get();
        let go = async {
            let sock = self.dial(&s.address).await?;
            let to = if let Sock::Tcp(s) = &sock { s.peer_addr().ok() } else { None };
            let mut c = Conn::new(sock);
            if self.cfg.proxy_protocol {
                c.io.write_all(net::proxy_line(client, to).as_bytes()).await?;
            }
            let (seq, p) = c.packet().await?;
            Ok::<_, std::io::Error>((c, seq, p))
        };
        tokio::time::timeout(t, go).await.map_err(|_| anyhow!("timeout")).and_then(|r| Ok(r?)).with_context(|| {
            match PORTS_USED.swap(false, Relaxed) {
                true => format!("connecting to {}: no local port is free; add addresses to backend.source", s.address),
                false => format!("connecting to {}", s.address),
            }
        })
    }
    /// Does it answer?
    pub async fn probe(&self, s: &Server) -> Result<()> {
        self.greet(s, Peer(None)).await.map(drop)
    }
    /// `client`: for whom the connection is, or None if it is for the proxy itself.
    async fn greet(&self, s: &Server, client: Peer) -> Result<(Conn, u32, u8)> {
        let (c, seq, p) = s.tried(self.reach(s, client).await)?;
        self.connects.fetch_add(1, Relaxed);
        s.connects.fetch_add(1, Relaxed);
        if p.first() == Some(&0xff) {
            let (code, text) = parse_error(&p);
            return Err(Refused(code, text).into());
        }
        let (info, id) = parse_greeting(&p).context("unsupported server greeting")?;
        if s.info.load().as_deref() != Some(&info) {
            tracing::info!(
                server = s.address,
                "{} is {} (default authentication {})",
                s.address,
                info.version,
                info.plugin
            );
            s.info.store(Some(Arc::new(info)));
        }
        Ok((c, id, seq))
    }

    pub fn cleartext_logins(&self) -> bool {
        self.cfg.cleartext_logins
    }

    pub fn start_monitoring(self: &Arc<Self>) {
        self.servers.start(self);
    }

    /// Open a connection and send a login without credentials. Returns the server's first answer.
    async fn open(&self, s: &Arc<Server>, l: &Login, client: Peer) -> Result<(BackConn, (u8, Bytes))> {
        let (mut c, id, seq) = self.greet(s, client).await?;
        let server_caps = s.info.load().as_ref().map(|i| i.caps).unwrap_or(0);
        let mut l = l.clone();
        l.caps = effective(l.caps, server_caps);
        let mut seq = seq.wrapping_add(1);
        let pack = if c.is_unix() { None } else { self.cfg.compression.iter().find(|m| server_caps & m.cap() != 0) };
        if let Some(m) = pack {
            l.caps |= m.cap();
            l.zstd = self.cfg.compression_level;
        }
        match &*self.tls.load() {
            // Nothing leaves the machine.
            _ if c.is_unix() => {}
            Some(_) if server_caps & cap::SSL != 0 => {
                l.caps |= cap::SSL;
                let mut b = BytesMut::new();
                // The server goes by these flags also for the packet that follows.
                b.put_u32_le(l.handshake_caps());
                b.put_u32_le(l.max_packet);
                b.put_u8(l.charset as u8);
                b.put_bytes(0, 23);
                c.send_packet(seq, &b).await?;
                seq = seq.wrapping_add(1);
                self.encrypt(s, &mut c).await?;
            }
            Some(_) if self.cfg.tls != BackendTls::Preferred => bail!("the server does not offer TLS"),
            _ => {}
        }
        c.send_packet(seq, &l.handshake_response(b"", NO_PLUGIN, &client.to_string())).await?;
        let r = c.packet().await.context("server closed the connection during login")?;
        c.server = Some(s.clone());
        let caps = l.caps & !(cap::SSL | cap::COMPRESS | cap::ZSTD);
        Ok((
            BackConn {
                c,
                id,
                caps,
                user: l.user,
                server: s.clone(),
                limit: RunLimit::default(),
                quiet: false,
                joined: Joined::default(),
                pack: pack.map(|m| m.method(self.cfg.compression_level)),
                from: client.0.map(|a| a.ip()),
                _open: Opened::new(s),
            },
            r,
        ))
    }

    /// Get a connection that is waiting for the client's proof of identity: a pooled one, if allowed, or new.
    pub async fn begin_login(&self, s: &Arc<Server>, l: &Login, client: Peer) -> Result<(BackConn, (u8, Bytes), bool)> {
        if self.pool_cfg.enabled {
            let caps = effective(l.caps, self.info(s).await?.caps);
            // The server goes by the address that it has been told, also when the user changes.
            let from = client.0.map(|a| a.ip());
            let fits = |b: &BackConn| b.caps == caps && (b.from == from || !self.cfg.proxy_protocol);
            while let Some(mut b) = self.take(|b| fits(b) && Arc::ptr_eq(&b.server, s)) {
                // The server checks the user again and resets the session, so any idle connection will do.
                let l = Login { caps, ..l.clone() };
                let r = async {
                    b.c.command(&frame(0, &l.change_user(&client.to_string()))).await?;
                    b.c.packet().await
                };
                if let Ok(r) = r.await {
                    b.user = l.user;
                    (b.limit, b.quiet) = Default::default();
                    return Ok((b, r, true));
                }
            }
        }
        self.open(s, l, client).await.map(|(b, r)| (b, r, false))
    }

    fn take(&self, ok: impl Fn(&BackConn) -> bool) -> Option<BackConn> {
        let mut idle = self.idle.lock();
        idle.retain(|i| i.since.elapsed() < self.pool_cfg.idle_timeout.get());
        loop {
            let at = idle.iter().rposition(|i| ok(&i.b))?;
            let i = idle.remove(at);
            if i.b.c.quiet() {
                return Some(i.b);
            }
        }
    }

    /// Keep a connection for later. Its session state is cleared first.
    pub async fn give_back(&self, mut b: BackConn) {
        if !self.pool_cfg.enabled || self.idle.lock().len() >= self.pool_cfg.max_idle || !b.c.rbuf.is_empty() {
            let _ = b.c.command(&frame(0, &[1])).await;
            return;
        }
        if reset(&mut b).await.is_ok() {
            let mut idle = self.idle.lock();
            if idle.len() < self.pool_cfg.max_idle {
                idle.push(Idle { b, since: Instant::now() });
            }
        }
    }
    pub fn idle_len(&self) -> usize {
        self.idle.lock().len()
    }
    pub fn expire_idle(&self) {
        self.idle.lock().retain(|i| i.since.elapsed() < self.pool_cfg.idle_timeout.get());
    }

    /// A pooled connection already authenticated as this user.
    pub fn take_for(&self, user: &str, caps: u32, ok: impl Fn(&BackConn) -> bool) -> Option<BackConn> {
        // With the PROXY protocol, the same name can be different accounts, depending on the client's address.
        if self.cfg.proxy_protocol {
            return None;
        }
        let primary = self.servers.now().primary.clone()?;
        self.take(|b| {
            b.user == user && Arc::ptr_eq(&b.server, &primary) && b.caps & cap::IN_KEY == caps & cap::IN_KEY && ok(b)
        })
    }

    pub async fn login(&self, s: &Arc<Server>, user: &str, pw: &str, caps: u32) -> Result<BackConn> {
        let l = Login {
            caps: caps | cap::PLUGIN_AUTH | cap::PROTOCOL_41 | cap::SECURE_CONNECTION | cap::LONG_PASSWORD,
            max_packet: 1 << 30,
            charset: 45,
            user: user.into(),
            ..Default::default()
        };
        let (mut b, r) = self.open(s, &l, Peer(None)).await?;
        auth::login(&mut b.c, r, pw).await?;
        b.start_compression();
        Ok(b)
    }
}

impl BackConn {
    /// The login is complete.
    pub fn start_compression(&mut self) {
        if let Some(m) = self.pack.take() {
            self.c.compress(m);
        }
    }
    /// MariaDB marks every query that reads a view of another database as if the current database had changed, and only
    /// newer clients are told what the mark is for. Without the report on the database, the mark means a real change.
    pub async fn only_changes(&mut self) -> Result<()> {
        if !std::mem::replace(&mut self.quiet, true) {
            let f = frame(0, b"\x03SET SESSION session_track_schema=OFF");
            exchange(&mut self.c, None, &f, Expect::Result, self.caps, Want::default()).await?;
        }
        Ok(())
    }
    /// Let the server end queries that run longer. The default = as the client has it. Its own value is kept in a user
    /// variable, so this takes one round trip.
    pub async fn limit_time(&mut self, limit: RunLimit) -> Result<()> {
        if limit == self.limit {
            return Ok(());
        }
        let RunLimit { ms, exact } = limit;
        let maria = self.server.info.load().as_ref().is_some_and(|i| i.version.contains("MariaDB"));
        // MySQL ends SELECT only, MariaDB all statements.
        let (var, max) = match maria {
            true => ("max_statement_time", format!("{}", ms as f64 / 1000.0)),
            false => ("max_execution_time", ms.to_string()),
        };
        let value = |own: &str| match (ms, maria) {
            _ if exact => max.clone(),
            (0, true) => own.into(),
            (0, false) => format!("CAST({own} AS UNSIGNED)"),
            (_, true) => format!("IF({own}>0 AND {own}<{max},{own},{max})"),
            (_, false) => format!("CAST(IF({own}>0 AND {own}<{max},{own},{max}) AS UNSIGNED)"),
        };
        let sql = if self.limit == RunLimit::default() {
            format!("SET @funcache_own_limit=@@SESSION.{var}, SESSION {var}={}", value(&format!("@@SESSION.{var}")))
        } else {
            format!("SET SESSION {var}={}", value("@funcache_own_limit"))
        };
        let p = [&[3], sql.as_bytes()].concat();
        let x = exchange(&mut self.c, None, &frame(0, &p), Expect::Result, self.caps, Want::default()).await?;
        // Not tried again with this connection: for old servers without this setting.
        self.limit = limit;
        if let Some(e) = x.error {
            static TOLD: AtomicBool = AtomicBool::new(false);
            if !TOLD.swap(true, Relaxed) {
                tracing::warn!(
                    server = self.server.address,
                    "{} does not accept a limit for the run time of queries (error {e})",
                    self.server.address
                );
            }
        }
        Ok(())
    }
}

pub async fn reset(b: &mut BackConn) -> Result<()> {
    let t = std::time::Duration::from_secs(5);
    let e =
        tokio::time::timeout(t, exchange(&mut b.c, None, &frame(0, &[0x1f]), Expect::Result, b.caps, Want::default()))
            .await??;
    anyhow::ensure!(e.error.is_none(), "connection reset refused");
    (b.limit, b.quiet) = Default::default();
    Ok(())
}

/// Flags used with the server for a client that asked for `client`.
pub fn effective(client: u32, server: u32) -> u32 {
    (client & cap::OFFERED & server)
        | cap::PROTOCOL_41
        | cap::SECURE_CONNECTION
        | cap::PLUGIN_AUTH
        | cap::PLUGIN_AUTH_LENENC
        | cap::LONG_PASSWORD
        | (server & cap::CONNECT_ATTRS)
        // Always on, so pooled connections do not depend on whether a database was named at login.
        | cap::CONNECT_WITH_DB
}

fn parse_greeting(p: &[u8]) -> Option<(ServerInfo, u32)> {
    let mut r = p.strip_prefix(&[10])?;
    let version = String::from_utf8_lossy(get_nul(&mut r)?).into_owned();
    if r.len() < 31 {
        return None;
    }
    let id = u32::from_le_bytes(r[..4].try_into().ok()?);
    let caps = u16::from_le_bytes([r[13], r[14]]) as u32 | (u16::from_le_bytes([r[18], r[19]]) as u32) << 16;
    let charset = r[15];
    let n = (r[20] as usize).saturating_sub(8).max(13);
    let mut tail = r.get(31 + n..)?;
    let plugin = String::from_utf8_lossy(get_nul(&mut tail).unwrap_or(tail)).into_owned();
    Some((ServerInfo { version, caps, charset, plugin }, id))
}

/// What to do with the response besides passing it on.
#[derive(Default)]
pub struct Want<'a> {
    /// Keep a copy up to this size.
    pub keep: usize,
    /// Compute a hash of the response.
    pub hash: bool,
    /// Called once if the response outgrows `keep`.
    pub too_large: Option<&'a mut (dyn FnMut() + Send)>,
    /// Called when the server has finished, before the client knows.
    pub finished: Option<&'a (dyn Fn() + Send + Sync)>,
    /// Called when the first part of the answer is here.
    pub answers: Option<&'a (dyn Fn() + Send + Sync)>,
}

#[derive(Default)]
pub struct Exec {
    pub status: Option<u16>,
    pub warnings: u16,
    /// What they are, if the result may be cached with them.
    pub told: Option<super::warnings::Told>,
    pub result_sets: u32,
    /// The number of MySQL, or the SQLSTATE of PostgreSQL read as a number to base 36.
    pub error: Option<u32>,
    pub stmt: Option<(u32, u16)>,
    pub status_at: Vec<u32>,
    pub wire: Option<Bytes>,
    pub hash: u64,
    pub bytes: u64,
    pub us: u64,
    /// How many queries of this proxy ran on the server meanwhile, this one included. 0 = unknown.
    pub load: f32,
    /// How old the data may have been already: the lag of a replica.
    pub behind_ms: u64,
    /// The client went away; the response was still read to the end for others.
    pub client_lost: bool,
    /// The server says that the session has changed, but not how.
    pub unexplained: bool,
    /// MongoDB: this is only the first part of the result.
    pub unfinished: bool,
}

/// Send a command to the server and pass the response to the client while it arrives.
///
/// When a copy is kept, reading from the server does not wait for a slow client: other clients may be
/// waiting for the same result.
pub async fn exchange(
    back: &mut Conn,
    mut client: Option<&mut Conn>,
    cmd: &[u8],
    expect: Expect,
    caps: u32,
    mut want: Want<'_>,
) -> Result<Exec> {
    let busy = back.server.clone().map(Busy::new);
    let running = || busy.as_ref().map_or(0.0, |b| b.all());
    let before = running();
    let t0 = Instant::now();
    let mut us = 0;
    back.command(cmd).await.context("server connection lost")?;
    let mut sc = Scanner::new(expect, caps & cap::DEPRECATE_EOF != 0);
    let mut keep = want.keep > 0;
    let mut held = crate::memory::Collecting::default();
    let mut out = BytesMut::new();
    let mut sent = 0;
    let mut bytes = 0;
    let mut lost = false;
    let mut hash = xxhash_rust::xxh3::Xxh3::new();
    loop {
        let n = sc.scan(&back.rbuf)?;
        if sc.done() {
            us = t0.elapsed().as_micros() as u64;
            want.finished.iter().for_each(|f| f());
        }
        if n > 0 {
            let chunk = back.rbuf.split_to(n);
            if bytes == 0 {
                want.answers.iter().for_each(|f| f());
            }
            bytes += n as u64;
            if want.hash {
                hash.update(&chunk);
            }
            if keep {
                if out.is_empty() {
                    out = chunk
                } else {
                    out.extend_from_slice(&chunk)
                }
                if out.len() > want.keep || !held.grow(out.len()) {
                    (keep, held) = (false, Default::default());
                    if let Some(f) = want.too_large.take() {
                        f();
                    }
                }
            } else {
                out = chunk;
                sent = 0;
            }
        }
        if !keep || sc.done() {
            // Nothing to gain from reading ahead: send everything we have.
            if sent < out.len() && !lost {
                if let Some(c) = client.as_deref_mut() {
                    if let Err(e) = c.send(&out[sent..]).await {
                        if !(keep && sc.done()) {
                            return Err(e).context("client connection lost");
                        }
                        lost = true;
                    }
                }
                sent = out.len();
            } else if lost && !keep {
                bail!("client connection lost");
            }
            if !keep {
                out.clear();
                sent = 0;
            }
        }
        if sc.done() {
            break;
        }
        if sc.infile {
            let c = client.as_deref_mut().context("unexpected LOCAL INFILE request")?;
            loop {
                let f = c.frame().await?.context("client connection lost")?;
                back.send(&f).await?;
                if f.len() == 4 {
                    break;
                }
            }
            sc.infile = false;
            continue;
        }
        let read = match client.as_deref_mut() {
            Some(c) if keep && sent < out.len() && !lost => {
                tokio::select! {
                    r = back.fill() => r,
                    w = c.io.write(&out[sent..]) => {
                        match w {
                            Ok(n) if n > 0 => sent += n,
                            _ => lost = true,
                        }
                        continue;
                    }
                }
            }
            _ => back.fill().await,
        };
        if read.context("server connection lost")? == 0 {
            bail!("server connection lost");
        }
    }
    Ok(Exec {
        status: sc.status,
        warnings: sc.warnings,
        told: None,
        result_sets: sc.result_sets,
        error: sc.error.map(u32::from),
        stmt: sc.stmt,
        status_at: sc.status_at,
        wire: keep.then(|| out.freeze()),
        hash: if want.hash { hash.digest() } else { 0 },
        bytes,
        us,
        load: (before + running()) / 2.0,
        behind_ms: 0,
        client_lost: lost,
        unexplained: sc.unexplained,
        unfinished: false,
    })
}

/// Rows of a query of our own, by lower-case column name.
pub async fn rows(b: &mut BackConn, sql: &str) -> Result<Vec<HashMap<String, Option<String>>>> {
    let mut p = vec![3];
    p.extend_from_slice(sql.as_bytes());
    let want = Want { keep: 4 << 20, ..Default::default() };
    let x = exchange(&mut b.c, None, &frame(0, &p), Expect::Result, b.caps, want).await?;
    parse_rows(&x.wire.context("answer too large")?)
}
pub fn parse_rows(wire: &[u8]) -> Result<Vec<HashMap<String, Option<String>>>> {
    let mut packets = vec![];
    let mut at = 0;
    while let Some(h) = wire.get(at..at + 4) {
        let end = at + 4 + super::wire::len3(h);
        packets.push(wire.get(at + 4..end).context("short answer")?);
        at = end;
    }
    let mut it = packets.into_iter();
    let first = it.next().context("empty answer")?;
    if first.first() == Some(&0xff) {
        bail!("{}", parse_error(first).1);
    }
    let text = |r: &mut &[u8]| -> Option<Option<String>> {
        if r.first() == Some(&0xfb) {
            *r = &r[1..];
            return Some(None);
        }
        let n = get_lenenc(r)? as usize;
        let s = String::from_utf8_lossy(r.get(..n)?).into_owned();
        *r = &r[n..];
        Some(Some(s))
    };
    let n = get_lenenc(&mut &first[..]).context("bad answer")? as usize;
    let mut names = vec![];
    for _ in 0..n {
        let mut d = it.next().context("short answer")?;
        // catalog, schema, table, original table, name
        let name = (0..5).map(|_| text(&mut d)).last().flatten().flatten().context("bad column")?;
        names.push(name.to_lowercase());
    }
    let mut out = vec![];
    for mut r in it {
        if r.first() == Some(&0xfe) && r.len() < 9 {
            continue; // end of the columns or rows
        }
        if r.first() == Some(&0xff) {
            bail!("{}", parse_error(r).1);
        }
        let row = names.iter().map(|k| Some((k.clone(), text(&mut r)?))).collect::<Option<_>>().context("bad row")?;
        out.push(row);
    }
    Ok(out)
}

/// Execute a cached query again on a connection whose session state already fits. `warnings`: may it have some?
pub async fn rerun(b: &mut BackConn, spec: &Spec, cmd: &Cmd, max: usize, warnings: bool) -> Result<Exec> {
    let mut x = rerun_only(b, spec, cmd, max).await?;
    if warnings {
        super::warnings::learn(b, &mut x).await?;
    }
    Ok(x)
}
async fn rerun_only(b: &mut BackConn, spec: &Spec, cmd: &Cmd, max: usize) -> Result<Exec> {
    let want = || Want { keep: max, hash: true, ..Default::default() };
    if spec.digest.unexplained.load(Relaxed) {
        b.only_changes().await?;
    }
    match cmd {
        Cmd::Query(q) => {
            let mut p = BytesMut::with_capacity(q.len() + 1);
            p.put_u8(3);
            p.extend_from_slice(q);
            exchange(&mut b.c, None, &frame(0, &p), Expect::Result, b.caps, want()).await
        }
        Cmd::Stmt { sql, exec } => {
            let mut p = BytesMut::with_capacity(sql.len() + 1);
            p.put_u8(0x16);
            p.extend_from_slice(sql);
            let r = exchange(&mut b.c, None, &frame(0, &p), Expect::Prepare, b.caps, Want::default()).await?;
            let Some((id, _)) = r.stmt.filter(|_| r.error.is_none()) else { return Ok(r) };
            p.clear();
            p.put_u8(0x17);
            p.put_u32_le(id);
            p.extend_from_slice(exec);
            let r = exchange(&mut b.c, None, &frame(0, &p), Expect::Result, b.caps, want()).await?;
            p.clear();
            p.put_u8(0x19);
            p.put_u32_le(id);
            b.c.command(&frame(0, &p)).await?;
            Ok(r)
        }
    }
}

/// SET NAMES arguments for the usual connection character sets.
fn names(charset: u16) -> Option<&'static str> {
    Some(match charset {
        8 => "latin1 COLLATE latin1_swedish_ci",
        33 => "utf8mb3 COLLATE utf8mb3_general_ci",
        45 => "utf8mb4 COLLATE utf8mb4_general_ci",
        46 => "utf8mb4 COLLATE utf8mb4_bin",
        63 => "binary",
        83 => "utf8mb3 COLLATE utf8mb3_bin",
        192 => "utf8mb3 COLLATE utf8mb3_unicode_ci",
        224 => "utf8mb4 COLLATE utf8mb4_unicode_ci",
        255 => "utf8mb4 COLLATE utf8mb4_0900_ai_ci",
        _ => return None,
    })
}

pub fn can_replay(charset: u16) -> bool {
    names(charset).is_some()
}

/// The commands for that, with their texts.
pub fn state_commands(ctx: &Ctx) -> Result<Vec<(u8, String)>> {
    let mut cmds: Vec<(u8, String)> = vec![];
    if !ctx.db.is_empty() {
        cmds.push((2, ctx.db.clone()));
    }
    cmds.push((3, format!("SET NAMES {}", names(ctx.charset).context("character set")?)));
    cmds.extend(ctx.set_log.iter().map(|s| (3, s.clone())));
    Ok(cmds)
}

/// Bring a freshly reset session into the state a query was cached under.
pub async fn replay(b: &mut BackConn, spec: &Spec) -> Result<()> {
    for (c, s) in state_commands(&spec.ctx)? {
        let mut p = vec![c];
        p.extend_from_slice(s.as_bytes());
        let e = exchange(&mut b.c, None, &frame(0, &p), Expect::Result, b.caps, Want::default()).await?;
        anyhow::ensure!(e.error.is_none(), "error {} from {s:?}", e.error.unwrap_or(0));
    }
    Ok(())
}

/// Connections of the prefetch account, by negotiated flags. Each remembers the state it was left in.
#[derive(Default)]
pub struct Dedicated(Mutex<HashMap<u32, Vec<(BackConn, u128)>>>);
impl Dedicated {
    pub fn take(&self, server: &Arc<Server>, caps: u32, ctx: u128) -> Option<(BackConn, u128)> {
        let mut m = self.0.lock();
        let v = m.get_mut(&caps)?;
        // The primary may have changed.
        v.retain(|c| Arc::ptr_eq(&c.0.server, server));
        let at = v.iter().position(|c| c.1 == ctx).or(v.len().checked_sub(1))?;
        Some(v.swap_remove(at))
    }
    pub fn clear(&self) {
        self.0.lock().clear();
    }
    pub fn put(&self, caps: u32, b: BackConn, ctx: u128) {
        self.0.lock().entry(caps).or_default().push((b, ctx));
    }
}
