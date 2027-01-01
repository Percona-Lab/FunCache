//! Logins of our own, with a password from the configuration.

use super::exchange::{ready, replay, rerun, rows, startup};
use super::login::connect;
use super::wire::{build, field, message};
use crate::app::App;
use crate::cache::{Cmd, Spec};
use crate::mysql::backend::{Backend, Exec};
use crate::mysql::wire::Conn;
use crate::policy::RunLimit;
use crate::topology::{Opened, Server};
use anyhow::{Context, Result, anyhow, bail, ensure};
use aws_lc_rs::{digest, hmac, pbkdf2, rand};
use base64::{Engine, prelude::BASE64_STANDARD as B64};
use std::sync::Arc;
use std::time::Duration;

pub struct Own {
    pub c: Conn,
    pub server: Arc<Server>,
    pub db: String,
    /// statement_timeout, as we have set it.
    limit: RunLimit,
    _open: Opened,
}

/// `more`: further parameters of the connection.
pub async fn login(b: &Backend, s: &Arc<Server>, user: &str, pw: &str, db: &str, more: &[(&str, &str)]) -> Result<Own> {
    let mut c = connect(b, s).await?;
    let mut p = vec![("user", user), ("database", db), ("application_name", "FunCache"), ("client_encoding", "UTF8")];
    p.extend(more);
    c.send(&startup(&p)).await?;
    loop {
        let m = message(&mut c).await?.context("the server closed the connection during login")?;
        ensure!(m[0] != b'E', "login of {user:?}: {}", field(&m[5..], b'M'));
        if m[0] != b'R' {
            continue;
        }
        let kind = m.get(5..9).map(|b| u32::from_be_bytes(b.try_into().unwrap())).context("bad message")?;
        match kind {
            0 => break,
            3 => {
                ensure!(
                    c.is_secure() || c.is_local() || b.cleartext_logins(),
                    "login of {user:?}: the server wants the password itself, and the connection has no encryption"
                );
                c.send(&build(b'p', &[pw.as_bytes(), b"\0"].concat())).await?;
            }
            5 => {
                use md5::{Digest, Md5};
                let hex = |b: &[u8]| b.iter().map(|b| format!("{b:02x}")).collect::<String>();
                let one = hex(&Md5::digest(format!("{pw}{user}")));
                let two = hex(&Md5::digest([one.as_bytes(), m.get(9..13).context("bad message")?].concat()));
                c.send(&build(b'p', format!("md5{two}\0").as_bytes())).await?;
            }
            10 => {
                let ok = m[9..].split(|b| *b == 0).any(|w| w == b"SCRAM-SHA-256");
                ensure!(ok, "login of {user:?}: the server offers no method that FunCache knows");
                scram(&mut c, pw).await.with_context(|| format!("login of {user:?}"))?;
            }
            k => bail!("login of {user:?}: the server wants method {k}, which FunCache does not have for its own"),
        }
    }
    let version = ready(&mut c).await?;
    super::session::note(s, &version);
    Ok(Own { c, server: s.clone(), db: db.into(), limit: RunLimit::default(), _open: Opened::new(s) })
}

/// To ask about the server as a whole: any database will do.
pub async fn login_any(b: &Backend, s: &Arc<Server>, user: &str, pw: &str, first: &[String]) -> Result<Own> {
    let mut why = None;
    for db in first.iter().map(|d| d.as_str()).chain(["postgres", "template1"]) {
        match tokio::time::timeout(Duration::from_secs(20), login(b, s, user, pw, db, &[])).await {
            Ok(Ok(c)) => return Ok(c),
            Ok(Err(e)) => why = why.or(Some(e)),
            Err(_) => why = why.or(Some(anyhow!("no answer to the login"))),
        }
    }
    Err(why.unwrap())
}

fn mac(key: &[u8], text: &[u8]) -> [u8; 32] {
    hmac::sign(&hmac::Key::new(hmac::HMAC_SHA256, key), text).as_ref().try_into().unwrap()
}

/// What to send, and what the server has to answer. `first`: our first message without its head.
pub fn proof(pw: &str, first: &str, server: &str) -> Result<(String, String)> {
    let get = |k: &str| server.split(',').find_map(|p| p.strip_prefix(k)).context("bad SCRAM message");
    let (nonce, salt, n) = (get("r=")?, B64.decode(get("s=")?)?, get("i=")?.parse::<u32>()?);
    ensure!(nonce.starts_with(first.split("r=").nth(1).unwrap_or("?")), "the server has changed the nonce");
    ensure!((1..=10_000_000).contains(&n), "bad number of iterations");
    let mut salted = [0u8; 32];
    pbkdf2::derive(pbkdf2::PBKDF2_HMAC_SHA256, n.try_into()?, &salt, pw.as_bytes(), &mut salted);
    let key = mac(&salted, b"Client Key");
    let stored = digest::digest(&digest::SHA256, &key);
    let last = format!("c=biws,r={nonce}");
    let all = format!("{first},{server},{last}");
    let sign = mac(stored.as_ref(), all.as_bytes());
    let proof: Vec<u8> = key.iter().zip(sign).map(|(a, b)| a ^ b).collect();
    let theirs = mac(&mac(&salted, b"Server Key"), all.as_bytes());
    Ok((format!("{last},p={}", B64.encode(proof)), format!("v={}", B64.encode(theirs))))
}

async fn scram(c: &mut Conn, pw: &str) -> Result<()> {
    let mut b = [0u8; 18];
    rand::fill(&mut b).ok().context("random numbers")?;
    let first = format!("n=,r={}", B64.encode(b));
    let body = format!("n,,{first}");
    let n = (body.len() as u32).to_be_bytes();
    c.send(&build(b'p', &[b"SCRAM-SHA-256\0", &n[..], body.as_bytes()].concat())).await?;
    let mut want = String::new();
    for step in [11, 12] {
        let m = message(c).await?.context("the server closed the connection")?;
        ensure!(m[0] != b'E', "{}", field(&m[5..], b'M'));
        let kind = m.get(5..9).map(|b| u32::from_be_bytes(b.try_into().unwrap()));
        ensure!(m[0] == b'R' && kind == Some(step), "unexpected message");
        let text = std::str::from_utf8(&m[9..])?;
        if step == 11 {
            let (p, w) = proof(pw, &first, text)?;
            want = w;
            c.send(&build(b'p', p.as_bytes())).await?;
        } else {
            ensure!(text == want, "the server does not know the password");
        }
    }
    Ok(())
}

/// Run a query again with the prefetch account. None = there is none, or it can't do this one.
pub async fn refresh(app: &App, spec: &Spec, cmd: &Cmd, max: usize, limit: RunLimit) -> Result<Option<Exec>> {
    let (Some(user), Some(pw), true) = (&app.cfg.prefetch.user, &app.cfg.prefetch.password, spec.ctx.replayable) else {
        return Ok(None);
    };
    let Some(server) = app.backend.servers.now().primary.clone() else { return Ok(None) };
    let old = {
        let mut all = app.pg_dedicated.lock();
        // The primary may have changed.
        all.retain(|c| Arc::ptr_eq(&c.0.server, &server));
        let same = all.iter().position(|c| c.1 == spec.ctx.id);
        same.or_else(|| all.iter().position(|c| c.0.db == spec.ctx.db)).map(|i| all.swap_remove(i))
    };
    let (mut own, state) = match old {
        Some(c) => c,
        None => (login(&app.backend, &server, user, pw, &spec.ctx.db, &[]).await?, 0),
    };
    if state != spec.ctx.id {
        replay(&mut own.c, spec, state == 0).await?;
        own.limit = RunLimit::default();
    }
    if own.limit != limit {
        rows(&mut own.c, &format!("set statement_timeout = {}", limit.ms)).await?;
        own.limit = limit;
    }
    let x = rerun(&mut own.c, cmd, max).await?;
    let mut all = app.pg_dedicated.lock();
    // Not one for each state of a session that there ever was.
    if all.len() >= app.cfg.prefetch.concurrency.max(1) {
        all.remove(0);
    }
    all.push((own, spec.ctx.id));
    Ok(Some(x))
}

#[cfg(test)]
mod tests {
    #[test]
    fn scram_example() {
        // From RFC 7677.
        let server = "r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096";
        let (p, v) = super::proof("pencil", "n=user,r=rOprNGfwEbeRWgbNEkqO", server).unwrap();
        assert!(p.ends_with(",p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ="));
        assert_eq!(v, "v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4=");
    }
}
