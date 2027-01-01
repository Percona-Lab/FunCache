//! Until it is clear who the client is. The login is passed on, and the proxy never has a password, except for methods
//! that send it as it is.
//!
//! Drivers also open connections only to watch the server. These never log in, and never get further than this.

use super::bson::{Build, elems, get};
use super::exchange::{ask, said};
use super::wire::{Msg, failure, message};
use crate::app::App;
use crate::config::BackendTls;
use crate::mysql::backend::Backend;
use crate::mysql::session::Port;
use crate::mysql::wire::{Conn, Io};
use crate::net::{Peer, proxy_header};
use crate::stats::{inc, now_ms};
use crate::topology::Server;
use anyhow::{Context, Result, anyhow, bail, ensure};
use std::sync::Arc;
use tokio::io::AsyncReadExt;

/// Who has logged in.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct User {
    /// For rules and limits: the name, with the database in front of it if that is not `admin`.
    pub name: String,
    pub account: String,
}

/// TLS, and a load balancer that says who the client is. false = closed.
pub async fn first(port: &Port, client: &mut Conn, peer: &mut Peer) -> Result<bool> {
    let common = &port.groups[0].common;
    let trusted = peer.0.is_some_and(|a| common.cfg.proxy_protocol_from.iter().any(|n| n.contains(a.ip())));
    let start = async |client: &mut Conn| {
        let Io::Plain(s) = &client.io else { bail!("already encrypted") };
        match s.peek().await? {
            None => Ok(None), // a port check
            Some(0x16) => {
                let acc = common.tls.load_full().context("client starts TLS, which is off")?;
                let Io::Plain(s) = std::mem::replace(&mut client.io, Io::Gone) else { bail!("already encrypted") };
                client.io = Io::Server(Box::new(acc.tls.accept(s).await.context("TLS with the client")?));
                Ok(Some(true))
            }
            Some(_) => Ok(Some(false)),
        }
    };
    match start(client).await? {
        None => return Ok(false),
        Some(false) if trusted => {
            let mut head = [0u8; 4];
            client.io.read_exact(&mut head).await?;
            match proxy_header(&mut client.io, head).await? {
                Some(from) => {
                    *peer = from.map_or(*peer, |a| Peer(Some(a)));
                    return Ok(start(client).await?.is_some());
                }
                None => client.rbuf.extend_from_slice(&head),
            }
        }
        _ => {}
    }
    Ok(true)
}

/// How long it is remembered that a server does not want TLS.
const PLAIN_MS: u64 = 60_000;

pub async fn connect(b: &Backend, s: &Arc<Server>) -> Result<Conn> {
    let plain = &b.plain;
    let go = async {
        let mut c = Conn::new(b.dial(&s.address).await?);
        // MongoDB has no message to ask for TLS: it either starts with that, or not.
        let maybe = b.cfg.tls == BackendTls::Preferred;
        let refused = || plain.get(&s.address).is_some_and(|t| *t > now_ms());
        if !c.is_unix() && b.cfg.tls != BackendTls::Disabled && !(maybe && (c.is_local() || refused())) {
            match b.encrypt(s, &mut c).await {
                Err(e) if maybe => {
                    tracing::debug!("{}: without TLS: {e:#}", s.address);
                    plain.insert(s.address.clone(), now_ms() + PLAIN_MS);
                    c = Conn::new(b.dial(&s.address).await?);
                }
                r => r?,
            }
        }
        c.server = Some(s.clone());
        anyhow::Ok(c)
    };
    let r = tokio::time::timeout(b.cfg.connect_timeout.get(), go).await;
    let c = r.unwrap_or_else(|_| bail!("timeout")).with_context(|| format!("connecting to {}", s.address));
    let c = s.tried(c)?;
    inc(&b.connects);
    inc(&s.connects);
    Ok(c)
}

/// What clients may know of the server. Drivers ask for the addresses of all members and would then connect to those,
/// past the proxy. A `mongos` has no such list, and drivers use all features with it: transactions, sessions, and
/// repeating writes. A server without replication stays what it is. `by`: this proxy, if clients need to know.
fn present(doc: &[u8], by: Option<&str>) -> Vec<u8> {
    let member = get(doc, "setName").is_some();
    let keep: &[&[u8]] = &[
        b"helloOk",
        b"maxBsonObjectSize",
        b"maxMessageSizeBytes",
        b"maxWriteBatchSize",
        b"localTime",
        b"logicalSessionTimeoutMinutes",
        b"connectionId",
        b"minWireVersion",
        b"maxWireVersion",
        b"saslSupportedMechs",
        b"speculativeAuthenticate",
        b"ok",
        b"$clusterTime",
        b"operationTime",
    ];
    // With `topologyVersion`, drivers would wait for changes on one connection, instead of asking every few seconds.
    let aside: [&[u8]; 2] = [b"topologyVersion", b"compression"];
    let mut b = Build::default();
    if member {
        // Also in front of a secondary: nobody else can be asked here.
        let old = get(doc, "ismaster").is_some();
        b = b.bool(if old { "ismaster" } else { "isWritablePrimary" }, true).str("msg", "isdbgrid");
    }
    if let Some(node) = by {
        b = b.object_id("serviceId", &blake3::hash(node.as_bytes()).as_bytes()[..12]);
    }
    let all = elems(doc).filter(|e| if member { keep.contains(&e.key) } else { !aside.contains(&e.key) });
    all.fold(b, |b, e| b.raw(e.raw)).end()
}

pub fn is_hello(m: &Msg) -> bool {
    matches!(m.command().key, b"hello" | b"isMaster" | b"ismaster")
}
pub fn is_login(m: &Msg) -> bool {
    matches!(m.command().key, b"saslStart" | b"saslContinue" | b"authenticate")
}

/// The option of drivers for several servers behind one address. They then stay on one connection for a cursor and for
/// a transaction, and insist on hearing with whom they speak.
const LOAD_BALANCED: &[u8] = b"loadBalanced";

/// Pass it on without what the proxy does not do.
pub async fn forward(back: &mut Conn, m: &Msg) -> Result<Msg> {
    let aside: [&[u8]; 3] = [b"compression", b"topologyVersion", b"maxAwaitTimeMS"];
    let all = elems(&m.body).filter(|e| !(is_hello(m) && (aside.contains(&e.key) || e.key == LOAD_BALANCED)));
    let body = all.fold(Build::default(), |b, e| b.raw(e.raw)).end();
    back.send(&m.with(&body)).await.context("server connection lost")?;
    let r = message(back).await?.context("server connection lost")?;
    Msg::parse(r).map_err(|e| anyhow!(e))
}

/// Who it is, as the server sees it.
async fn identity(back: &mut Conn) -> Result<User> {
    let r = ask(back, &Build::default().int("connectionStatus", 1).str("$db", "admin").end()).await?;
    let list = get(&r, "authInfo").and_then(|i| get(i.doc()?, "authenticatedUsers"));
    let Some(u) = list.and_then(|l| elems(l.array()?).next()) else { return Ok(User::default()) };
    let of = |k: &str| get(u.val, k).and_then(|v| v.str()).unwrap_or("");
    let (name, db) = (of("user"), of("db"));
    Ok(User { name: short(name, db), account: format!("{name}@{db}") })
}

/// The name of a user for rules.
pub fn short(name: &str, db: &str) -> String {
    if matches!(db, "admin" | "$external") { name.into() } else { format!("{db}.{name}") }
}

/// One step of a login. The user, if that was the last one; the client gets the second part when he is let in.
pub async fn step(
    app: &App,
    client: &mut Conn,
    back: &mut Conn,
    m: &Msg,
    peer: Peer,
    reads: bool,
) -> Result<Option<(User, Vec<u8>)>> {
    let exposed = client.is_secure() && !back.is_secure() && !back.is_local() && !app.cfg.backend.cleartext_logins;
    let how = m.get("mechanism").and_then(|e| e.str()).unwrap_or("");
    if exposed && matches!(how, "PLAIN" | "MONGODB-OIDC") {
        tracing::warn!(
            "{peer}: login refused: its password would go to the server without encryption. Use TLS there (backend.tls), \
             or set backend.cleartext_logins = true if the network is safe"
        );
        let why = "login refused: FunCache has no encrypted connection to the server";
        client.send(&m.answer(&failure(18, "AuthenticationFailed", why))).await?;
        return Ok(None);
    }
    let r = forward(back, m).await?;
    // Not the primary any more. The driver tries again, and then there may be another one.
    let member = is_hello(m) && !reads && r.get("setName").is_some();
    ensure!(
        !member || ["isWritablePrimary", "ismaster"].iter().any(|k| r.get(k).is_some_and(|p| p.yes())),
        "no primary"
    );
    let failed = said(&r.body).error.is_some();
    let spec = r.get("speculativeAuthenticate").and_then(|s| s.doc());
    let done = !failed
        && match is_hello(m) {
            true => spec.is_some_and(|s| get(s, "done").is_some_and(|d| d.yes()) || get(s, "dbname").is_some()),
            false => m.command().key == b"authenticate" || r.get("done").is_some_and(|d| d.yes()),
        };
    let by = m.get("loadBalanced").is_some_and(|l| l.yes()).then_some(app.common.node.as_str());
    let body = if is_hello(m) { present(&r.body, by) } else { r.body.to_vec() };
    let answer = m.answer(&body);
    if done {
        return Ok(Some((identity(back).await?, answer)));
    }
    client.send(&answer).await?;
    if failed && !is_hello(m) {
        inc(&app.reg.t().auth_failed);
        let why = r.get("errmsg").and_then(|e| e.str()).unwrap_or("");
        tracing::info!("{peer}: login refused: {why}");
    }
    Ok(None)
}

/// The next message of the client, while nothing else is going on. None = one of both has closed.
pub async fn next(client: &mut Conn, back: &mut Conn) -> Result<Option<Msg>> {
    tokio::select! {
        biased;
        m = message(client) => {
            let Some(m) = m? else { return Ok(None) };
            Msg::parse(m).map(Some).map_err(|e| anyhow!(e))
        }
        n = back.fill() => {
            ensure!(n? == 0, "the server sent something that nobody has asked for");
            Ok(None)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn hello() {
        let d = |set: bool| {
            let b =
                Build::default().bool("isWritablePrimary", false).int("maxWireVersion", 25).int("topologyVersion", 1);
            let b = if set { b.str("setName", "rs").str("me", "db1:27017") } else { b };
            b.double("ok", 1.0).end()
        };
        let r = present(&d(true), None);
        assert_eq!(get(&r, "msg").unwrap().str(), Some("isdbgrid"));
        assert!(get(&r, "isWritablePrimary").unwrap().yes() && get(&r, "maxWireVersion").is_some());
        for k in ["me", "setName", "topologyVersion"] {
            assert!(get(&r, k).is_none(), "{k}");
        }
        let r = present(&d(true), Some("00aa"));
        assert!(get(&r, "serviceId").is_some_and(|i| i.val.len() == 12));
        let r = present(&d(false), None);
        assert!(get(&r, "serviceId").is_none());
        assert!(get(&r, "msg").is_none() && !get(&r, "isWritablePrimary").unwrap().yes());
        assert!(get(&r, "topologyVersion").is_none());
    }
}
