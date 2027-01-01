//! Logins of our own, with a password from the configuration.

use super::bson::{self, Build, elems, get};
use super::exchange::{ask, rerun};
use super::login::connect;
use crate::app::App;
use crate::mysql::backend::{Backend, Exec};
use crate::mysql::wire::Conn;
use crate::pgsql::auth::proof;
use crate::policy::RunLimit;
use crate::topology::{Opened, Server};
use anyhow::{Context, Result, ensure};
use base64::{Engine, prelude::BASE64_STANDARD as B64};
use bytes::Bytes;
use std::sync::Arc;
use std::time::Duration;

pub struct Own {
    pub c: Conn,
    /// What the server has said about itself.
    pub hello: Bytes,
    server: Arc<Server>,
    _open: Opened,
}

fn hello() -> Vec<u8> {
    let name = |k: &str, v: &str| Build::default().str(k, v);
    let client = Build::default()
        .doc("application", &name("name", "FunCache").end())
        .doc("driver", &name("name", "FunCache").str("version", env!("CARGO_PKG_VERSION")).end())
        .doc("os", &name("type", std::env::consts::OS).end())
        .end();
    Build::default().int("hello", 1).doc("client", &client).str("$db", "admin").end()
}

/// The account is in the database `admin`.
pub async fn login(b: &Backend, s: &Arc<Server>, user: &str, pw: &str) -> Result<Own> {
    let go = async {
        let mut c = connect(b, s).await?;
        let hello = ask(&mut c, &hello()).await?;
        if !user.is_empty() {
            scram(&mut c, user, pw).await.with_context(|| format!("login of {user:?}"))?;
        }
        anyhow::Ok(Own { c, hello, server: s.clone(), _open: Opened::new(s) })
    };
    tokio::time::timeout(Duration::from_secs(20), go).await.context("no answer to the login")?
}

/// Run a query again with the prefetch account. None = there is none.
pub async fn refresh(app: &App, command: &[u8], max: usize, limit: RunLimit) -> Result<Option<Exec>> {
    let (Some(user), Some(pw)) = (&app.cfg.prefetch.user, &app.cfg.prefetch.password) else { return Ok(None) };
    let Some(server) = app.backend.servers.now().primary.clone() else { return Ok(None) };
    let old = {
        let mut all = app.mongo.own.lock();
        // The primary may have changed, and the server closes connections that nobody uses.
        all.retain(|o| Arc::ptr_eq(&o.server, &server) && o.c.quiet());
        all.pop()
    };
    let mut own = match old {
        Some(o) => o,
        None => login(&app.backend, &server, user, pw).await?,
    };
    // Also what clients have read from secondaries: the primary has the newest data.
    let b = elems(command).filter(|e| e.key != b"$readPreference").fold(Build::default(), |b, e| b.raw(e.raw));
    let x = rerun(&mut own.c, &b.end(), max, limit.ms).await?;
    let mut all = app.mongo.own.lock();
    if all.len() < app.cfg.prefetch.concurrency.max(1) {
        all.push(own);
    }
    Ok(Some(x))
}

async fn scram(c: &mut Conn, user: &str, pw: &str) -> Result<()> {
    let mut b = [0u8; 18];
    aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
    let first = format!("n={},r={}", user.replace('=', "=3D").replace(',', "=2C"), B64.encode(b));
    let start = Build::default()
        .int("saslStart", 1)
        .str("mechanism", "SCRAM-SHA-256")
        .binary("payload", format!("n,,{first}").as_bytes())
        .doc("options", &Build::default().bool("skipEmptyExchange", true).end())
        .str("$db", "admin");
    let r = ask(c, &start.end()).await?;
    let text = |r: &Bytes| {
        let p = get(r, "payload").and_then(|p| p.binary()).context("bad answer")?;
        Ok::<_, anyhow::Error>(std::str::from_utf8(p)?.to_string())
    };
    let id = get(&r, "conversationId").and_then(|i| i.int()).unwrap_or(1) as i32;
    let (proof, want) = proof(pw, &first, &text(&r)?)?;
    let next = |p: &[u8]| {
        Build::default().int("saslContinue", 1).int("conversationId", id).binary("payload", p).str("$db", "admin").end()
    };
    let mut r = ask(c, &next(proof.as_bytes())).await?;
    ensure!(text(&r)? == want, "the server does not know the password");
    while !get(&r, "done").is_some_and(|d: bson::Elem| d.yes()) {
        r = ask(c, &next(b"")).await?;
    }
    Ok(())
}
