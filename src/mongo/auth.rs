//! Logins of our own, with a password from the configuration.

use super::bson::{self, Build, get};
use super::exchange::ask;
use super::login::connect;
use crate::mysql::backend::Backend;
use crate::mysql::wire::Conn;
use crate::pgsql::auth::proof;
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
        anyhow::Ok(Own { c, hello, _open: Opened::new(s) })
    };
    tokio::time::timeout(Duration::from_secs(20), go).await.context("no answer to the login")?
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
