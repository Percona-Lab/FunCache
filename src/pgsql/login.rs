//! From the first byte to the first ReadyForQuery. The proxy passes the login on and never has a password, except for
//! methods that send it as it is.

use super::wire::{self, Startup, build, fatal, message, parse_error};
use crate::app::App;
use crate::config::BackendTls;
use crate::mysql::backend::Backend;
use crate::mysql::session::Port;
use crate::mysql::wire::{Conn, Io};
use crate::net::{Peer, proxy_header};
use crate::stats::inc;
use crate::topology::Server;
use anyhow::{Context, Result, bail, ensure};
use bytes::{BufMut, Bytes, BytesMut};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};

pub const DENIED: &str = "28000";

/// What a new connection wants.
pub enum Wish {
    Session(Startup),
    /// Handled, or closed.
    Nothing,
}

/// Until the client has said who it is. TLS may start on the way.
pub async fn first(port: &Port, client: &mut Conn, peer: &mut Peer) -> Result<Wish> {
    let common = &port.groups[0].common;
    let mut trusted = peer.0.is_some_and(|a| common.cfg.proxy_protocol_from.iter().any(|n| n.contains(a.ip())));
    loop {
        // TLS without asking first, possible since version 17.
        if let Io::Plain(s) = &client.io {
            match s.peek().await? {
                None => return Ok(Wish::Nothing), // a port check
                Some(0x16) => {
                    encrypt(port, client).await?;
                    let Io::Server(s) = &client.io else { bail!("no TLS") };
                    ensure!(s.get_ref().1.alpn_protocol() == Some(b"postgresql"), "TLS client of another protocol");
                    continue;
                }
                Some(_) => {}
            }
        }
        // Without reading ahead: TLS may start right behind it.
        let mut head = [0u8; 4];
        if client.io.read_exact(&mut head).await.is_err() {
            return Ok(Wish::Nothing);
        }
        if std::mem::take(&mut trusted) {
            if let Some(from) = proxy_header(&mut client.io, head).await? {
                *peer = from.map_or(*peer, |a| Peer(Some(a)));
                continue;
            }
        }
        let n = u32::from_be_bytes(head) as usize;
        // The limit of the server.
        ensure!((8..=10_000).contains(&n), "not a PostgreSQL client");
        let mut raw = vec![0; n];
        raw[..4].copy_from_slice(&head);
        client.io.read_exact(&mut raw[4..]).await?;
        match u32::from_be_bytes(raw[4..8].try_into()?) {
            wire::SSL if common.pg_tls.load().is_some() && !client.is_secure() => {
                client.send(b"S").await?;
                encrypt(port, client).await?;
            }
            wire::SSL | wire::GSSENC => client.send(b"N").await?,
            wire::CANCEL => {
                cancel(port, raw.into()).await?;
                return Ok(Wish::Nothing);
            }
            v if v >> 16 == 3 => {
                let Some(s) = Startup::parse(raw.into()) else {
                    client.send(&fatal(DENIED, "no PostgreSQL user name specified in startup packet")).await?;
                    return Ok(Wish::Nothing);
                };
                return Ok(Wish::Session(s));
            }
            _ => {
                client.send(&fatal("0A000", "FunCache supports only version 3 of the protocol")).await?;
                return Ok(Wish::Nothing);
            }
        }
    }
}

async fn encrypt(port: &Port, client: &mut Conn) -> Result<()> {
    let acc = port.groups[0].common.pg_tls.load_full().context("client asked for TLS, which is off")?;
    let Io::Plain(s) = std::mem::replace(&mut client.io, Io::Gone) else { bail!("already encrypted") };
    client.io = Io::Server(Box::new(acc.tls.accept(s).await.context("TLS with the client")?));
    Ok(())
}

/// A client wants to cancel its query. That comes on a connection of its own, with the key that the server has given.
async fn cancel(port: &Port, raw: Bytes) -> Result<()> {
    let known = port.groups[0].common.cancel.get(&raw.slice(8..)).map(|x| x.clone());
    let pass = async |app: &Arc<App>, server: &Arc<Server>| -> Result<()> {
        let mut c = connect(&app.backend, server).await?;
        c.send(&raw).await?;
        // The server closes when it has done it; the client waits for that.
        let _ = c.fill().await?;
        Ok(())
    };
    if let Some((app, server)) = known {
        return pass(&app, &server).await;
    }
    // It may be a session at another proxy. The server with this key does it, and others ignore it.
    let _few = port.groups[0].common.strangers.acquire().await?;
    let servers = port.groups.iter().flat_map(|a| {
        let all = a.backend.servers.servers.load_full();
        all.iter().filter(|s| s.seen.load().error.is_none()).map(|s| (a.clone(), s.clone())).collect::<Vec<_>>()
    });
    let all = servers.take(64).collect::<Vec<_>>();
    futures_util::future::join_all(all.iter().map(|(a, s)| async {
        if let Err(e) = tokio::time::timeout(Duration::from_secs(3), pass(a, s)).await.unwrap_or_else(|e| Err(e.into()))
        {
            tracing::debug!("cancel request to {}: {e:#}", s.address);
        }
    }))
    .await;
    Ok(())
}

pub async fn connect(b: &Backend, s: &Arc<Server>) -> Result<Conn> {
    let tls = b.cfg.tls;
    let go = async {
        let mut c = Conn::new(b.dial(&s.address).await?);
        // Encryption that nobody has asked for, and that is not checked, would be of no use on the same machine, and
        // it prevents some logins.
        if !c.is_unix() && tls != BackendTls::Disabled && !(tls == BackendTls::Preferred && c.is_local()) {
            c.send(&[8u32.to_be_bytes(), wire::SSL.to_be_bytes()].concat()).await?;
            match c.io.read_u8().await? {
                b'S' => b.encrypt(s, &mut c).await?,
                b'N' if tls == BackendTls::Preferred => {}
                b'N' => bail!("the server does not offer TLS"),
                _ => bail!("no PostgreSQL server"),
            }
        }
        c.server = Some(s.clone());
        Ok(c)
    };
    let r = tokio::time::timeout(b.cfg.connect_timeout.get(), go).await;
    let c = r.unwrap_or_else(|_| bail!("timeout")).with_context(|| format!("connecting to {}", s.address));
    let c = s.tried(c)?;
    inc(&b.connects);
    inc(&s.connects);
    Ok(c)
}

const PLUS: &[u8] = b"SCRAM-SHA-256-PLUS";
/// Methods that hand over something as good as a password.
const TOKENS: [&[u8]; 1] = [b"OAUTHBEARER"];

/// Have both ends the same certificate? Then a login that is bound to the certificate works through the proxy.
fn same_certificate(app: &App, back: &Conn) -> bool {
    let Io::Client(s) = &back.io else { return false };
    let theirs = s.get_ref().1.peer_certificates().and_then(|c| c.first());
    app.common.pg_tls.load().as_ref().is_some_and(|a| theirs == Some(&a.cert))
}

/// Pass the login on until the server has accepted it, which the client does not know yet: the message is returned.
/// None = refused, and the client has been told.
pub async fn relay(app: &App, client: &mut Conn, back: &mut Conn, user: &str, peer: Peer) -> Result<Option<Bytes>> {
    let exposed = client.is_secure() && !back.is_secure() && !back.is_local() && !app.cfg.backend.cleartext_logins;
    // Has the client had to prove anything? And has the server offered to bind the login to TLS, which we have hidden?
    let (mut asked, mut hidden) = (false, false);
    loop {
        let m = tokio::select! {
            biased;
            m = message(back) => m?.context("server closed the connection during login")?,
            m = message(client) => {
                let Some(m) = m? else { return Ok(None) };
                // "y": I could have done it, but you do not offer it.
                if hidden && m.get(5..).is_some_and(|b| b.starts_with(b"SCRAM-SHA-256\0") && b.get(18) == Some(&b'y')) {
                    tracing::warn!(
                        "{peer}: login of {user:?} refused: with TLS on both sides, the login of PostgreSQL is bound to the \
                         certificate of the server. Use the same certificate and key for FunCache (tls.cert), or let the \
                         clients connect with channel_binding=disable"
                    );
                    let why = "FunCache cannot pass on a login with channel binding: connect with channel_binding=disable, \
                               or give FunCache the certificate of the server";
                    client.send(&fatal(DENIED, why)).await?;
                    return Ok(None);
                }
                back.send(&m).await?;
                continue;
            }
        };
        match m[0] {
            b'R' => {
                let kind = m.get(5..9).map(|b| u32::from_be_bytes(b.try_into().unwrap()));
                let list = || m[9..].split(|b| *b == 0).filter(|w| !w.is_empty());
                let open = kind == Some(3) || kind == Some(10) && list().all(|w| TOKENS.contains(&w));
                if open && exposed {
                    tracing::warn!(
                        "{peer}: login of {user:?} refused: its password would go to the server without encryption. Use TLS \
                         there (backend.tls), or set backend.cleartext_logins = true if the network is safe"
                    );
                    let why =
                        format!("login of user \"{user}\" refused: FunCache has no encrypted connection to the server");
                    client.send(&fatal(DENIED, &why)).await?;
                    return Ok(None);
                }
                match kind {
                    Some(0) => {
                        // For the server, everybody comes from the proxy: rules for local users without a password
                        // must not let others in.
                        let same = if back.is_unix() {
                            client.uid() == Some(unsafe { libc::geteuid() })
                        } else {
                            client.is_unix() || peer.0.is_some_and(|a| a.ip().is_loopback())
                        };
                        if !asked && back.is_local() && !same {
                            tracing::warn!(
                                "{peer}: login of {user:?} refused: the server lets the proxy in without a password, as \
                                 it is on the same machine. Change trust or peer in pg_hba.conf to scram-sha-256"
                            );
                            let why = format!(
                                "login of user \"{user}\" refused: the server has not asked for a password (FunCache)"
                            );
                            client.send(&fatal(DENIED, &why)).await?;
                            return Ok(None);
                        }
                        return Ok(Some(m));
                    }
                    Some(10) if list().any(|w| w == PLUS) && !(client.is_tls() && same_certificate(app, back)) => {
                        hidden = true;
                        let mut b = BytesMut::new();
                        b.put_u32(10);
                        for w in list().filter(|w| *w != PLUS) {
                            b.put_slice(w);
                            b.put_u8(0);
                        }
                        b.put_u8(0);
                        client.send(&build(b'R', &b)).await?;
                    }
                    _ => client.send(&m).await?,
                }
                asked = true;
            }
            b'E' => {
                inc(&app.reg.t().auth_failed);
                client.send(&m).await?;
                tracing::info!("{peer}: login of {user:?} refused: {}", parse_error(&m).1);
                return Ok(None);
            }
            _ => client.send(&m).await?,
        }
    }
}

/// Close politely.
pub async fn close(c: &mut Conn) {
    let _ = tokio::time::timeout(std::time::Duration::from_secs(1), c.io.shutdown()).await;
}
