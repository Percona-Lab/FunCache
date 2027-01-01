//! Connections to a PostgreSQL server that gets copies of queries. See `crate::mirror`.

use super::auth::{Own, login};
use super::exchange::{Run, close_statements, exchange, execute, number};
use super::wire::build;
use crate::cache::{Cmd, Ctx};
use crate::mysql::backend::{Backend, Exec, Want};
use crate::topology::Server;
use anyhow::{Result, ensure};
use bytes::Bytes;
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

const MAX_STATEMENTS: usize = 200;

pub struct Link {
    own: Own,
    /// The session is in this state.
    ctx: Option<Arc<Ctx>>,
    /// Nothing has been set since the login.
    fresh: bool,
    /// The state after changes in a transaction. The next one starts from a reset.
    set_inside: Option<Arc<Ctx>>,
    /// Isolation level of the open transaction.
    level: Option<&'static str>,
    /// As the server says: I = no transaction, T = in one, E = in a failed one.
    state: u8,
    /// Names of prepared statements, by text and types.
    prepared: HashMap<(Bytes, Bytes), Bytes>,
    count: u64,
    pub refused: Vec<(String, String)>,
}

impl Link {
    pub async fn open(b: &Backend, s: &Arc<Server>, user: &str, pw: &str, db: &str) -> Result<Self> {
        Ok(Link {
            own: login(b, s, user, pw, db, &[]).await?,
            ctx: None,
            fresh: true,
            set_inside: None,
            level: None,
            state: b'I',
            prepared: HashMap::new(),
            count: 0,
            refused: vec![],
        })
    }
    pub fn fits(&self, c: &Arc<Ctx>) -> bool {
        self.ctx.as_ref().is_some_and(|mine| crate::mirror::fits(mine, c))
    }
    /// A connection is for one database.
    pub fn convertible(&self, c: &Ctx) -> bool {
        self.own.db == c.db
    }
    pub fn alive(&self) -> bool {
        self.own.c.quiet()
    }
    pub async fn id(&mut self) -> Option<String> {
        Some(super::topology::facts(&mut self.own.c, "").await.ok()?.id)
    }

    async fn send(&mut self, b: &[u8]) -> Result<(Exec, String, usize)> {
        let (x, seen) = exchange(&mut self.own.c, None, b, Want::default()).await?;
        ensure!(!seen.copy, "the server wants to copy data");
        self.state = seen.state;
        Ok((x, seen.message, seen.parsed))
    }
    async fn simple(&mut self, sql: &[u8]) -> Result<(Exec, String)> {
        let (x, m, _) = self.send(&build(b'Q', &[sql, b"\0"].concat())).await?;
        Ok((x, m))
    }
    async fn tell(&mut self, sql: &str) -> Result<Option<String>> {
        let (x, m) = self.simple(sql.as_bytes()).await?;
        Ok(x.error.map(|e| format!("error {}: {m}", super::exchange::code(e))))
    }
    async fn must(&mut self, sql: &str) -> Result<()> {
        let r = self.tell(sql).await?;
        ensure!(r.is_none(), "{sql}: {}", r.unwrap_or_default());
        Ok(())
    }

    /// The same settings as in the session that the query comes from. What the server does not accept is no reason to
    /// give up: often the query does not depend on it.
    async fn enter(&mut self, c: &Arc<Ctx>, limit: Duration) -> Result<()> {
        (self.ctx, self.set_inside) = (None, None);
        if !std::mem::replace(&mut self.fresh, false) {
            self.prepared.clear();
            self.must("DISCARD ALL").await?;
        }
        for sql in &c.set_log {
            if let Some(why) = self.tell(sql).await? {
                self.refused.push((sql.clone(), why));
            }
        }
        // Whatever a query calls: nothing changes there. After the settings of the client, which may say something else.
        self.must("SET SESSION CHARACTERISTICS AS TRANSACTION READ ONLY").await?;
        self.must(&format!("SET statement_timeout = {}", limit.as_millis())).await?;
        self.ctx = Some(c.clone());
        Ok(())
    }

    /// The client has changed a setting in its transaction. An error must not end it here.
    async fn set_inside(&mut self, c: &Arc<Ctx>) -> Result<()> {
        for sql in &c.set_log {
            self.must("SAVEPOINT funcache").await?;
            if let Some(why) = self.tell(sql).await? {
                self.refused.push((sql.clone(), why));
                self.must("ROLLBACK TO SAVEPOINT funcache").await?;
            }
            self.must("RELEASE SAVEPOINT funcache").await?;
        }
        (self.set_inside, self.ctx) = (Some(c.clone()), None);
        Ok(())
    }

    pub async fn begin(
        &mut self,
        c: &Arc<Ctx>,
        level: Option<&'static str>,
        limit: Duration,
    ) -> Result<(Exec, String)> {
        if !self.fits(c) {
            self.enter(c, limit).await?;
        }
        self.level = level;
        self.start().await
    }
    /// Only for reading, as all others of the session.
    async fn start(&mut self) -> Result<(Exec, String)> {
        let level = self.level.map(|l| format!(" ISOLATION LEVEL {l}")).unwrap_or_default();
        self.simple(format!("BEGIN{level}").as_bytes()).await
    }
    pub async fn end(&mut self, rollback: bool) -> Result<(Exec, String)> {
        self.simple(if rollback { b"ROLLBACK" } else { b"COMMIT" }).await
    }
    /// SET TRANSACTION, at the start of one.
    pub async fn level(&mut self, l: &'static str) -> Result<()> {
        self.level = Some(l);
        let sql = format!("SET TRANSACTION ISOLATION LEVEL {l}");
        if let Some(why) = self.tell(&sql).await? {
            self.refused.push((sql, why));
        }
        Ok(())
    }

    /// Run a query and throw the result away. Returns the message of an error. `inside`: in a transaction. `named`: the
    /// client has prepared it, and may run it again.
    pub async fn run(
        &mut self,
        c: &Arc<Ctx>,
        cmd: &Cmd,
        named: bool,
        limit: Duration,
        inside: bool,
    ) -> Result<(Exec, String)> {
        if inside && self.state != b'T' {
            // An error ends a transaction. That of the client may go on, as it had none, or a savepoint.
            self.must("ROLLBACK").await?;
            let (x, m) = self.start().await?;
            ensure!(x.error.is_none(), "{m}");
            // Settings made in it are gone, too.
            if self.set_inside.take().is_some() {
                self.set_inside(c).await?;
            }
        }
        if inside && !self.set_inside.as_ref().map_or_else(|| self.fits(c), |now| crate::mirror::fits(now, c)) {
            self.set_inside(c).await?;
        } else if !inside && !self.fits(c) {
            self.enter(c, limit).await?;
        }
        let (sql, exec) = match cmd {
            Cmd::Query(q) => return self.simple(q).await,
            Cmd::Stmt { sql, exec } => (sql, exec),
        };
        let Some(r) = Run::decode(exec) else { anyhow::bail!("bad description of a query") };
        if !named {
            let (x, m, _) = self.send(&execute(&r, b"", Some(sql))).await?;
            return Ok((x, m));
        }
        let key = (sql.clone(), r.types.clone());
        if let Some(name) = self.prepared.get(&key).cloned() {
            let (x, m, _) = self.send(&execute(&r, &name, None)).await?;
            // For example because a table has changed since. The next one prepares it again.
            if x.error.is_some_and(|e| [number("0A000"), number("26000")].contains(&e)) {
                self.prepared.remove(&key);
            }
            return Ok((x, m));
        }
        if self.prepared.len() >= MAX_STATEMENTS {
            let old: Vec<_> = self.prepared.drain().map(|s| s.1).collect();
            self.send(&close_statements(&old)).await?;
        }
        self.count += 1;
        let name = Bytes::from(format!("fc{}", self.count));
        let (x, m, parsed) = self.send(&execute(&r, &name, Some(sql))).await?;
        if parsed > 0 {
            self.prepared.insert(key, name);
        }
        Ok((x, m))
    }
}
