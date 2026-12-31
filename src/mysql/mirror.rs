//! Connections to a server that gets copies of queries. See `crate::mirror`.

use super::backend::{BackConn, Backend, Exec, Want, exchange, reset, rows, state_commands};
use super::wire::{Expect, frame, len3, parse_error};
use crate::cache::{Cmd, Ctx};
use crate::topology::Server;
use anyhow::{Result, ensure};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_STATEMENTS: usize = 200;

pub struct Link {
    b: BackConn,
    /// The flags of the clients it is for. The server may have agreed to fewer.
    caps: u32,
    /// The session is in this state.
    ctx: Option<Arc<Ctx>>,
    /// Nothing has been set since the login or the last reset.
    fresh: bool,
    /// The state after changes in a transaction. The next one starts from a reset.
    set_inside: Option<Arc<Ctx>>,
    prepared: HashMap<Bytes, u32>,
    /// Statements for the state of the session that the server did not accept, with its message.
    pub refused: Vec<(String, String)>,
}

/// Users do not matter: all queries run as the user of the mirror.
pub fn same(a: &Ctx, b: &Ctx) -> bool {
    (a.charset, a.caps, &a.db, &a.set_log) == (b.charset, b.caps, &b.db, &b.set_log)
}

/// The message of the error that a response ends with, if that much of it was kept.
fn message(wire: Option<&Bytes>) -> String {
    let (mut rest, mut last) = (wire.map_or(&[][..], |w| w), &[][..]);
    while let Some(p) = rest.get(..4).and_then(|h| rest.get(4..4 + len3(h))) {
        (last, rest) = (p, &rest[4 + p.len()..]);
    }
    if last.first() == Some(&0xff) { parse_error(last).1 } else { String::new() }
}

impl Link {
    pub async fn open(b: &Backend, s: &Arc<Server>, user: &str, pw: &str, caps: u32) -> Result<Self> {
        let b = b.login(s, user, pw, caps).await?;
        Ok(Link { b, caps, ctx: None, fresh: true, set_inside: None, prepared: HashMap::new(), refused: vec![] })
    }
    pub fn fits(&self, c: &Arc<Ctx>) -> bool {
        self.ctx.as_ref().is_some_and(|mine| crate::mirror::fits(mine, c))
    }
    /// Can the session be brought into this state?
    pub fn convertible(&self, c: &Ctx) -> bool {
        self.caps == c.caps
    }
    /// Not closed by the server.
    pub fn alive(&self) -> bool {
        self.b.c.quiet()
    }
    /// Which server this is.
    pub async fn id(&mut self) -> Option<String> {
        rows(&mut self.b, "select @@server_uuid as id").await.ok()?.first()?.get("id")?.clone()
    }

    async fn tell(&mut self, command: u8, text: &str) -> Result<Option<String>> {
        let p = [&[command], text.as_bytes()].concat();
        let want = Want { keep: 4096, ..Default::default() };
        let x = exchange(&mut self.b.c, None, &frame(0, &p), Expect::Result, self.b.caps, want).await?;
        Ok(x.error.map(|e| format!("error {e}: {}", message(x.wire.as_ref()))))
    }

    /// The same database, character set and settings as the session that the query comes from. What the server does not
    /// know is no reason to give up: often the query does not depend on it.
    async fn enter(&mut self, c: &Arc<Ctx>, limit: Duration) -> Result<()> {
        (self.ctx, self.set_inside) = (None, None);
        if !std::mem::replace(&mut self.fresh, false) {
            self.prepared.clear();
            reset(&mut self.b).await?;
        }
        self.set(c).await?;
        // Whatever a query calls: nothing changes there. After the settings of the client, which may say something else.
        for sql in ["SET SESSION TRANSACTION READ ONLY", "SET SESSION autocommit=1"] {
            let r = self.tell(3, sql).await?;
            ensure!(r.is_none(), "{sql}: {}", r.unwrap_or_default());
        }
        self.b.limit_time(limit.as_millis() as u64).await?;
        self.ctx = Some(c.clone());
        Ok(())
    }

    async fn set(&mut self, c: &Ctx) -> Result<()> {
        for (command, text) in state_commands(c)? {
            if let Some(why) = self.tell(command, &text).await? {
                self.refused.push((if command == 2 { format!("USE {text}") } else { text }, why));
            }
        }
        Ok(())
    }

    /// Start a transaction, only for reading, as all others of the session.
    pub async fn begin(
        &mut self,
        c: &Arc<Ctx>,
        snapshot: bool,
        level: Option<&str>,
        limit: Duration,
    ) -> Result<(Exec, String)> {
        if !self.fits(c) {
            self.enter(c, limit).await?;
        }
        if let Some(l) = level {
            let sql = format!("SET TRANSACTION ISOLATION LEVEL {l}");
            if let Some(why) = self.tell(3, &sql).await? {
                self.refused.push((sql, why));
            }
        }
        let how: &[u8] = if snapshot { b" WITH CONSISTENT SNAPSHOT" } else { b"" };
        self.short(&[&[3], b"START TRANSACTION", how]).await
    }
    pub async fn end(&mut self, rollback: bool) -> Result<(Exec, String)> {
        self.short(&[&[3], if rollback { b"ROLLBACK" } else { b"COMMIT" }]).await
    }
    async fn short(&mut self, p: &[&[u8]]) -> Result<(Exec, String)> {
        let x = self.send(p, Expect::Result).await?;
        let m = if x.error.is_some() { message(x.wire.as_ref()) } else { String::new() };
        Ok((x, m))
    }

    async fn send(&mut self, p: &[&[u8]], expect: Expect) -> Result<Exec> {
        let want = Want { keep: 4096, ..Default::default() };
        exchange(&mut self.b.c, None, &frame(0, &p.concat()), expect, self.b.caps, want).await
    }

    /// Run a query and throw the result away. Returns the message of an error. `inside`: in a transaction.
    pub async fn run(&mut self, c: &Arc<Ctx>, cmd: &Cmd, limit: Duration, inside: bool) -> Result<(Exec, String)> {
        if inside && !self.set_inside.as_ref().map_or_else(|| self.fits(c), |now| crate::mirror::fits(now, c)) {
            // The client has changed something in its transaction. A reset would end it here.
            self.set(c).await?;
            self.set_inside = Some(c.clone());
            self.ctx = None;
        } else if !inside && !self.fits(c) {
            self.enter(c, limit).await?;
        }
        let x = match cmd {
            Cmd::Query(q) => self.send(&[&[3], q], Expect::Result).await?,
            Cmd::Stmt { sql, exec } => {
                let id = match self.prepared.get(sql) {
                    Some(id) => *id,
                    None => {
                        if self.prepared.len() >= MAX_STATEMENTS {
                            let old: Vec<_> = self.prepared.drain().map(|s| s.1).collect();
                            for id in old {
                                self.b.c.command(&frame(0, &[&[0x19], &id.to_le_bytes()[..]].concat())).await?;
                            }
                        }
                        let x = self.send(&[&[0x16], sql], Expect::Prepare).await?;
                        let Some((id, _)) = x.stmt.filter(|_| x.error.is_none()) else {
                            let m = message(x.wire.as_ref());
                            return Ok((x, m));
                        };
                        self.prepared.insert(sql.clone(), id);
                        id
                    }
                };
                self.send(&[&[0x17], &id.to_le_bytes(), exec], Expect::Result).await?
            }
        };
        let m = if x.error.is_some() { message(x.wire.as_ref()) } else { String::new() };
        Ok((x, m))
    }
}
