//! Connections to a MongoDB server that gets copies of queries. See `crate::mirror`.

use super::auth::{Own, login};
use super::bson::{Build, elems, get};
use super::exchange::parts;
use super::shape;
use crate::cache::Cmd;
use crate::mysql::backend::{Backend, Exec};
use crate::topology::Server;
use anyhow::{Result, bail};
use std::sync::Arc;
use std::time::Duration;

/// Each command names its database and carries its settings, so any connection does for any query.
pub struct Link(Own);

impl Link {
    pub async fn open(b: &Backend, s: &Arc<Server>, user: &str, pw: &str) -> Result<Self> {
        Ok(Link(login(b, s, user, pw).await?))
    }
    pub fn alive(&self) -> bool {
        self.0.c.quiet()
    }
    pub async fn id(&mut self) -> Option<String> {
        Some(super::topology::facts(&mut self.0).await.ok()?.0.id)
    }
    /// Run a query with all parts of its result, and throw them away. Returns the message of an error.
    pub async fn run(&mut self, cmd: &Cmd, limit: Duration) -> Result<(Exec, String)> {
        let Cmd::Query(q) = cmd else { bail!("not a command") };
        // The server may be a secondary, which answers only those who allow it.
        let own = get(q, "$readPreference").filter(|p| !shape::primary(p));
        let b = elems(q).filter(|e| e.key != b"$readPreference").fold(Build::default(), |b, e| b.raw(e.raw));
        let b = match own {
            Some(p) => b.raw(p.raw),
            None => b.doc("$readPreference", &Build::default().str("mode", "primaryPreferred").end()),
        };
        let (mut x, mut message) = (Exec::default(), String::new());
        let (bytes, us) = parts(&mut self.0.c, &b.end(), limit.as_millis() as u64, |doc, s| {
            if let Some(e) = s.error {
                x.error = Some(e);
                message = super::changes::text(doc, "errmsg").to_string();
            }
            true
        })
        .await?;
        (x.bytes, x.us) = (bytes, us);
        Ok((x, message))
    }
}
