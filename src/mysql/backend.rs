//! Connections to the MySQL server: connecting, idle pool, running queries.

use super::auth::{self, Login, NO_PLUGIN};
use super::wire::{Conn, Expect, Io, Scanner, cap, frame, get_nul, parse_error};
use crate::cache::{Cmd, Spec};
use crate::config::{self, BackendTls};
use anyhow::{Context, Result, anyhow, bail};
use arc_swap::ArcSwapOption;
use bytes::{BufMut, Bytes, BytesMut};
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Instant;
use tokio::io::AsyncWriteExt;
use tokio::net::TcpStream;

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
}

struct Idle {
    b: BackConn,
    since: Instant,
}

pub struct Backend {
    cfg: config::Backend,
    pool_cfg: config::Pool,
    tls: Option<(tokio_rustls::TlsConnector, ServerName<'static>)>,
    pub info: ArcSwapOption<ServerInfo>,
    idle: Mutex<Vec<Idle>>,
    pub connects: AtomicU64,
}

impl Backend {
    pub fn new(cfg: &config::Backend, pool: &config::Pool) -> Result<Self> {
        let tls = (cfg.tls != BackendTls::Disabled).then(|| super::tls::connector(cfg)).transpose()?;
        let host = cfg.address.rsplit_once(':').context("backend.address: use host:port")?.0;
        let host = host.trim_matches(['[', ']']).to_string();
        let tls = match tls {
            Some(t) => Some((t, ServerName::try_from(host).map_err(|_| anyhow!("backend.address: bad host name"))?)),
            None => None,
        };
        Ok(Backend {
            cfg: cfg.clone(),
            pool_cfg: pool.clone(),
            tls,
            info: ArcSwapOption::empty(),
            idle: Mutex::new(vec![]),
            connects: AtomicU64::new(0),
        })
    }

    /// Server description, connecting once to learn it if needed.
    pub async fn server(&self) -> Result<Arc<ServerInfo>> {
        if let Some(i) = self.info.load_full() {
            return Ok(i);
        }
        self.greet().await?;
        self.info.load_full().context("no server information")
    }

    async fn greet(&self) -> Result<(Conn, u32, u8)> {
        let t = self.cfg.connect_timeout.get();
        let go = async {
            let mut c = Conn::new(TcpStream::connect(&self.cfg.address).await?);
            let (seq, p) = c.packet().await?;
            Ok::<_, std::io::Error>((c, seq, p))
        };
        let (c, seq, p) = tokio::time::timeout(t, go)
            .await
            .map_err(|_| anyhow!("timeout"))
            .and_then(|r| Ok(r?))
            .with_context(|| format!("connecting to {}", self.cfg.address))?;
        self.connects.fetch_add(1, Relaxed);
        if p.first() == Some(&0xff) {
            bail!("{}", parse_error(&p).1);
        }
        let (info, id) = parse_greeting(&p).context("unsupported server greeting")?;
        if self.info.load().as_deref() != Some(&info) {
            tracing::info!("backend is {} (default authentication {})", info.version, info.plugin);
            self.info.store(Some(Arc::new(info)));
        }
        Ok((c, id, seq))
    }

    /// Open a connection and send a login without credentials. Returns the server's first answer.
    async fn open(&self, l: &Login, client: &str) -> Result<(BackConn, (u8, Bytes))> {
        let (mut c, id, seq) = self.greet().await?;
        let server_caps = self.info.load().as_ref().map(|i| i.caps).unwrap_or(0);
        let mut l = l.clone();
        l.caps = effective(l.caps, server_caps);
        let mut seq = seq.wrapping_add(1);
        match &self.tls {
            Some((conn, name)) if server_caps & cap::SSL != 0 => {
                l.caps |= cap::SSL;
                let mut b = BytesMut::new();
                b.put_u32_le(l.caps);
                b.put_u32_le(l.max_packet);
                b.put_u8(l.charset as u8);
                b.put_bytes(0, 23);
                c.send_packet(seq, &b).await?;
                seq = seq.wrapping_add(1);
                let Io::Tcp(s) = std::mem::replace(&mut c.io, Io::Gone) else { bail!("already encrypted") };
                c.io = Io::Client(Box::new(conn.connect(name.clone(), s).await.context("TLS to the server")?));
            }
            Some(_) if self.cfg.tls != BackendTls::Preferred => bail!("the server does not offer TLS"),
            _ => {}
        }
        c.send_packet(seq, &l.handshake_response(b"", NO_PLUGIN, client)).await?;
        let r = c.packet().await.context("server closed the connection during login")?;
        Ok((BackConn { c, id, caps: l.caps & !cap::SSL, user: l.user }, r))
    }

    /// Get a connection that is waiting for the client's proof of identity: a pooled one, if allowed, or new.
    pub async fn begin_login(&self, l: &Login, client: &str) -> Result<(BackConn, (u8, Bytes), bool)> {
        if self.pool_cfg.enabled {
            let caps = effective(l.caps, self.server().await?.caps);
            while let Some(mut b) = self.take(|b| b.caps == caps) {
                // The server checks the user again and resets the session, so any idle connection will do.
                let l = Login { caps, ..l.clone() };
                let r = async {
                    b.c.send_packet(0, &l.change_user(client)).await?;
                    b.c.packet().await
                };
                if let Ok(r) = r.await {
                    b.user = l.user;
                    return Ok((b, r, true));
                }
            }
        }
        self.open(l, client).await.map(|(b, r)| (b, r, false))
    }

    fn take(&self, ok: impl Fn(&BackConn) -> bool) -> Option<BackConn> {
        let mut idle = self.idle.lock();
        idle.retain(|i| i.since.elapsed() < self.pool_cfg.idle_timeout.get());
        loop {
            let at = idle.iter().rposition(|i| ok(&i.b))?;
            let mut i = idle.remove(at);
            // A healthy idle connection has nothing to read.
            let quiet = match &mut i.b.c.io {
                Io::Tcp(s) => matches!(s.try_read(&mut [0]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock),
                Io::Client(s) => {
                    matches!(s.get_mut().0.try_read(&mut [0]), Err(e) if e.kind() == std::io::ErrorKind::WouldBlock)
                }
                _ => false,
            };
            if quiet {
                return Some(i.b);
            }
        }
    }

    /// Keep a connection for later. Its session state is cleared first.
    pub async fn give_back(&self, mut b: BackConn) {
        if !self.pool_cfg.enabled || self.idle.lock().len() >= self.pool_cfg.max_idle || !b.c.rbuf.is_empty() {
            let _ = b.c.send_packet(0, &[1]).await;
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
    pub fn take_for(&self, user: &str, caps: u32) -> Option<BackConn> {
        self.take(|b| b.user == user && b.caps & cap::IN_KEY == caps & cap::IN_KEY)
    }

    pub async fn login(&self, user: &str, pw: &str, caps: u32) -> Result<BackConn> {
        let l = Login {
            caps: caps | cap::PLUGIN_AUTH | cap::PROTOCOL_41,
            max_packet: 1 << 30,
            charset: 45,
            user: user.into(),
            ..Default::default()
        };
        let (mut b, r) = self.open(&l, "").await?;
        auth::login(&mut b.c, r, pw).await?;
        Ok(b)
    }
}

pub async fn reset(b: &mut BackConn) -> Result<()> {
    let t = std::time::Duration::from_secs(5);
    let e =
        tokio::time::timeout(t, exchange(&mut b.c, None, &frame(0, &[0x1f]), Expect::Result, b.caps, Want::default()))
            .await??;
    anyhow::ensure!(e.error.is_none(), "connection reset refused");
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
}

pub struct Exec {
    pub status: Option<u16>,
    pub warnings: u16,
    pub result_sets: u32,
    pub error: Option<u16>,
    pub stmt: Option<(u32, u16)>,
    pub status_at: Vec<u32>,
    pub wire: Option<Bytes>,
    pub hash: u64,
    pub bytes: u64,
    pub us: u64,
    /// The client went away; the response was still read to the end for others.
    pub client_lost: bool,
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
    let t0 = Instant::now();
    let mut us = 0;
    back.send(cmd).await.context("server connection lost")?;
    let mut sc = Scanner::new(expect, caps & cap::DEPRECATE_EOF != 0);
    let mut keep = want.keep > 0;
    let mut out = BytesMut::new();
    let mut sent = 0;
    let mut bytes = 0;
    let mut lost = false;
    let mut hash = xxhash_rust::xxh3::Xxh3::new();
    loop {
        let n = sc.scan(&back.rbuf)?;
        if sc.done() {
            us = t0.elapsed().as_micros() as u64;
        }
        if n > 0 {
            let chunk = back.rbuf.split_to(n);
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
                if out.len() > want.keep {
                    keep = false;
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
        result_sets: sc.result_sets,
        error: sc.error,
        stmt: sc.stmt,
        status_at: sc.status_at,
        wire: keep.then(|| out.freeze()),
        hash: if want.hash { hash.digest() } else { 0 },
        bytes,
        us,
        client_lost: lost,
    })
}

/// Execute a cached query again on a connection whose session state already fits.
pub async fn rerun(b: &mut BackConn, spec: &Spec, max: usize) -> Result<Exec> {
    let want = || Want { keep: max, hash: true, too_large: None };
    match &spec.cmd {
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
            b.c.send(&frame(0, &p)).await?;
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

/// Bring a freshly reset session into the state a query was cached under.
pub async fn replay(b: &mut BackConn, spec: &Spec) -> Result<()> {
    let mut cmds: Vec<(u8, String)> = vec![];
    if !spec.ctx.db.is_empty() {
        cmds.push((2, spec.ctx.db.clone()));
    }
    cmds.push((3, format!("SET NAMES {}", names(spec.ctx.charset).context("character set")?)));
    cmds.extend(spec.ctx.set_log.iter().map(|s| (3, s.clone())));
    for (c, s) in cmds {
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
    pub fn take(&self, caps: u32, ctx: u128) -> Option<(BackConn, u128)> {
        let mut m = self.0.lock();
        let v = m.get_mut(&caps)?;
        let at = v.iter().position(|c| c.1 == ctx).or(v.len().checked_sub(1))?;
        Some(v.swap_remove(at))
    }
    pub fn put(&self, caps: u32, b: BackConn, ctx: u128) {
        self.0.lock().entry(caps).or_default().push((b, ctx));
    }
}
