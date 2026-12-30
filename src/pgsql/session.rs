//! One client connection and its server connection.

use super::login::{self, DENIED, Wish};
use super::pump::{Event, Pump};
use super::wire::{Startup, fatal, message, parse_error};
use crate::app::{App, Msg, Open};
use crate::mysql::backend::ServerInfo;
use crate::mysql::session::Port;
use crate::mysql::wire::Conn;
use crate::net::{Peer, Sock};
use crate::query::{Member, Placed};
use crate::stats::{Client, Doing, add, inc};
use crate::tenants::{Refused, Seat};
use crate::topology::{Opened, Server};
use anyhow::{Context, Result};
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

const FULL: &str = "53300";
const GONE: &str = "57P01";

struct Session {
    app: Arc<App>,
    client: Conn,
    back: Conn,
    pump: Pump,
    user: String,
    server: Arc<Server>,
    /// Process id on the server.
    pid: u32,
    _key: Option<Key>,
    _member: Member,
    _seat: Seat,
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
    let login = tokio::time::timeout(Duration::from_secs(30), async {
        match login::first(&port, &mut client, &mut peer).await? {
            Wish::Session(s) => begin(&port, &mut client, s, peer).await,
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
    let id = port.groups[0].common.conn_id();
    let (to, mut jobs) = mpsc::channel(1);
    let cut = Arc::new(Notify::new());
    let open = Open {
        id: s.pid,
        server: s.server.clone(),
        user: s.user.clone().into(),
        reads: port.reads,
        to,
        wrong_since: AtomicU64::new(0),
        told: AtomicBool::new(false),
        cut: cut.clone(),
    };
    s.app.conn_ids.insert(id, open);
    if s.app.suspended(&s.user) {
        cut.notify_one();
    }
    let r = tokio::select! {
        r = s.run(&mut jobs) => r,
        _ = cut.notified() => {
            // Not into the middle of something else.
            if s.pump.quiet() {
                let _ = s.client.send(&fatal(GONE, "terminating connection: suspended, or the server is gone (FunCache)")).await;
            }
            Ok(())
        }
    };
    s.app.conn_ids.remove(&id);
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
    let go = async {
        let s = app.backend.choose(port.reads, app.cfg.reads.fallback, &[]).await?;
        let c = login::connect(app, &s).await?;
        anyhow::Ok((s, c))
    };
    let (server, mut back) = match go.await {
        Ok(x) => x,
        Err(e) => {
            tracing::warn!("{}: {e:#}", app.cfg.cluster);
            client.send(&fatal("57P03", "FunCache cannot reach the PostgreSQL server")).await?;
            return Ok(None);
        }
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
    let (mut pid, mut key) = (0, None);
    let transaction = loop {
        let m = message(&mut back).await?.context("server closed the connection during login")?;
        match m[0] {
            // The same key for the client, so that pg_backend_pid() and the like mean what they say.
            b'K' if m.len() > 9 => {
                pid = u32::from_be_bytes(m[5..9].try_into()?);
                let k = m.slice(5..);
                common.cancel.insert(k.clone(), (app.clone(), server.clone()));
                key = Some(Key(app.clone(), k));
            }
            b'S' => note(&server, &m[5..]),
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
    let (app, user) = (app.clone(), start.user);
    Ok(Some(move |mut client: Conn| Session {
        pump: Pump::new(&mut client, &mut back, transaction),
        app,
        client,
        back,
        user,
        server,
        pid,
        _key: key,
        _member: member,
        _seat: seat,
        _at: at,
        _open: open,
    }))
}

/// Remember the version of the server.
fn note(s: &Server, parameter: &[u8]) {
    let mut w = parameter.split(|b| *b == 0).map(String::from_utf8_lossy);
    if let (Some("server_version"), Some(v)) = (w.next().as_deref(), w.next()) {
        let version = format!("PostgreSQL {v}");
        if s.info.load().as_ref().is_none_or(|i| i.version != version) {
            tracing::info!("{} is {version}", s.address);
            s.info.store(Some(Arc::new(ServerInfo { version, caps: 0, charset: 0, plugin: String::new() })));
        }
    }
}

impl Session {
    async fn run(&mut self, jobs: &mut mpsc::Receiver<Msg>) -> Result<()> {
        let mut doing = Client::new(self.app.clone());
        let mut counted = 0;
        let mut leaving = false;
        loop {
            let s = &self.pump.state;
            doing.now(match s.transaction {
                _ if s.waiting > 0 => Doing::Active,
                b'I' => Doing::Idle,
                _ => Doing::InTransaction,
            });
            let n = s.queries - std::mem::replace(&mut counted, s.queries);
            if n > 0 {
                let t = self.app.reg.t();
                [&t.queries, &t.bypass, &self._seat.0.u().queries].into_iter().for_each(|c| add(c, n));
            }
            if leaving && s.idle() && self.pump.quiet() {
                self.client.send(&fatal(GONE, "terminating connection: the servers have changed (FunCache)")).await?;
                return Ok(());
            }
            tokio::select! {
                e = self.pump.run(&mut self.client, &mut self.back) => if let Event::End = e? { return Ok(()) },
                // Refreshes are only for sessions that have registered.
                Some(Msg::Leave) = jobs.recv() => leaving = true,
            }
        }
    }
}
