//! One client connection and its server connection.

use super::bson::{self, Build, elems};
use super::cursors::{Parts, Plan, Source, like_ours, store};
use super::exchange::{ask, exchange, rerun};
use super::login::{self, User};
use super::wire::{Msg, failure, length};
use super::{exchange::said, shape, wire};
use crate::app::{App, Handle, Msg as Job, Open};
use crate::cache::{Cmd, Ctx, Entry};
use crate::limiter::Work;
use crate::mysql::backend::{Exec, Want};
use crate::mysql::session::Port;
use crate::mysql::wire::Conn;
use crate::net::{Peer, Sock};
use crate::policy::{No, RunLimit};
use crate::query::{self, Core, Fault, Later, Member, Placed, Protocol, Refusal, enter_database, first16};
use crate::sql::Kind;
use crate::stats::{Client, Digest, Doing, Source as From, add, inc, now_ms};
use crate::tenants::Refused;
use crate::topology::{Opened, Server};
use anyhow::{Result, anyhow, bail};
use bytes::Bytes;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, mpsc};

struct Session {
    q: Core,
    client: Conn,
    back: Conn,
    peer: Peer,
    doing: Client,
    user: User,
    /// The command that is being handled.
    now: Msg,
    digest: Option<Arc<Digest>>,
    /// The client by its address and user. Its sessions have numbers of their own.
    me: u64,
    limit: RunLimit,
    /// The cursor that the current answer has, if its result may be stored when it is complete.
    started: Option<i64>,
    about: Option<Arc<Ctx>>,
    jobs: mpsc::Receiver<Job>,
    reads: bool,
    leaving: bool,
    /// It is older than `connection_max_age`.
    aged: bool,
    /// The last command was in a transaction that goes on.
    inside: bool,
    _member: Member,
    _at: Placed,
    _open: Opened,
}

pub async fn serve(port: Arc<Port>, sock: Sock, mut peer: Peer) {
    let mut client = Conn::new(sock);
    // Only one: who watches the server does not say for whom.
    let app = port.groups[0].clone();
    let id = app.common.conn_id();
    let first = tokio::time::timeout(Duration::from_secs(30), login::first(&port, &mut client, &mut peer));
    match first.await {
        Ok(Ok(true)) => {}
        Ok(Ok(false)) => return crate::pgsql::login::close(&mut client).await,
        Ok(Err(e)) => return tracing::debug!("{peer}: login: {e:#}"),
        Err(_) => return tracing::debug!("{peer}: login timed out"),
    }
    // Drivers also have connections that only ask now and then how the server is.
    let begun = tokio::select! {
        b = begin(&app, port.reads, &mut client, peer, id) => b,
        _ = app.common.too_late() => Ok(None),
    };
    let mut s = match begun {
        Ok(Some(b)) => b(client),
        Ok(None) => return crate::pgsql::login::close(&mut client).await,
        Err(e) => return tracing::debug!("{peer}: login: {e:#}"),
    };
    let cut = Arc::new(Notify::new());
    let open = Open {
        id,
        server: s.q.server.clone(),
        user: s.q.user.clone().into(),
        reads: port.reads,
        to: s.q.handle.jobs.clone(),
        handle: s.q.handle.clone(),
        wrong_since: AtomicU64::new(0),
        told: AtomicBool::new(false),
        since: Instant::now(),
        aged: AtomicBool::new(false),
        cut: cut.clone(),
    };
    crate::log::session(&app.cfg.cluster, &s.q.user, id);
    app.conn_ids.insert(id, open);
    // The servers may have changed during the login.
    s.leaving = app.conn_ids.get(&id).is_some_and(|o| !app.right_server(&o));
    if app.suspended(&s.q.user) {
        cut.notify_one();
    }
    let r = tokio::select! {
        // First, so that a suspended user gets no further answer.
        biased;
        _ = cut.notified() => Ok(()),
        r = s.talk() => r,
    };
    app.conn_ids.remove(&id);
    s.q.unregister();
    if let Err(e) = r {
        tracing::debug!("{peer}: {e:#}");
    }
    crate::pgsql::login::close(&mut s.client).await;
}

/// Connect to the server, and pass on what comes before the first command and the login. The rest of the session gets
/// the client's connection at the end.
async fn begin(
    app: &Arc<App>,
    reads: bool,
    client: &mut Conn,
    peer: Peer,
    id: u32,
) -> Result<Option<impl FnOnce(Conn) -> Session + use<>>> {
    let full = || app.common.open.load(Relaxed) > app.common.cfg.max_connections as u64;
    if full() {
        inc(&app.reg.t().too_many_connections);
        bail!("too many connections");
    }
    let mut tried: Vec<Arc<Server>> = vec![];
    let (server, mut back) = loop {
        let s = app.backend.choose(reads, app.cfg.reads.fallback, &tried).await?;
        match login::connect(&app.backend, &s).await {
            Ok(c) => break (s, c),
            // Another replica may work.
            Err(e) if reads && tried.len() < 3 && !tried.iter().any(|t| Arc::ptr_eq(t, &s)) => {
                tracing::warn!(server = s.address, "{}: {e:#}", app.cfg.cluster);
                tried.push(s);
            }
            // Drivers take a closed connection for a server that is gone, which is right.
            Err(e) => {
                tracing::warn!("{}: {e:#}", app.cfg.cluster);
                return Ok(None);
            }
        }
    };
    let (at, open) = (Placed::new(server.clone()), Opened::new(&server));
    let start = async {
        loop {
            let Some(m) = login::next(client, &mut back).await? else { return Ok(None) };
            if login::is_hello(&m) || login::is_login(&m) {
                if let Some((u, answer)) = login::step(app, client, &mut back, &m, peer, reads).await? {
                    return anyhow::Ok(Some((u, Some(answer), m)));
                }
            } else {
                return Ok(Some((User::default(), None, m)));
            }
        }
    };
    let (user, answer, first) = tokio::select! {
        x = start => match x? {
            Some(x) => x,
            None => return Ok(None),
        },
        // While it only watches, it has to follow the primary, too. The old one may not answer any more.
        _ = app.backend.servers.moved(&server), if !reads => return Ok(None),
    };
    let member = Member::new(app.clone());
    let refused = match (member.full(), app.seat(&user.name)) {
        (false, Ok(s)) => Ok(s),
        (true, _) => Err((true, "too many connections (FunCache)".to_string())),
        (_, Err(Refused::TooMany)) => {
            Err((true, format!("too many connections for user \"{}\" (FunCache)", user.name)))
        }
        (_, Err(Refused::Suspended)) => Err((false, format!("user \"{}\" is suspended (FunCache)", user.name))),
    };
    let seat = match refused {
        Ok(s) => s,
        Err((many, why)) => {
            add(&app.reg.t().too_many_connections, many as u64);
            client.send(&first.answer(&failure(18, "AuthenticationFailed", &why))).await?;
            return Ok(None);
        }
    };
    let waiting = match answer {
        Some(a) => {
            client.send(&a).await?;
            None
        }
        None => Some(first),
    };
    let app = app.clone();
    Ok(Some(move |mut client: Conn| {
        // Back to where it was read from.
        if let Some(m) = waiting {
            let rest = std::mem::take(&mut client.rbuf);
            client.rbuf.extend_from_slice(&m.raw);
            client.rbuf.extend_from_slice(&rest);
        }
        let (tx, jobs) = mpsc::channel(1);
        let handle = Handle { idle_since: AtomicU64::new(0), keeps: AtomicBool::new(false), jobs: tx };
        let mut q = Core::new(app.clone(), server, user.name.clone(), String::new(), seat, id, handle);
        q.mongodb = true;
        let mut s = Session {
            doing: Client::new(app),
            q,
            client,
            back,
            peer,
            user,
            now: Msg::default(),
            digest: None,
            me: 0,
            limit: RunLimit::default(),
            started: None,
            about: None,
            jobs,
            reads,
            leaving: false,
            aged: false,
            inside: false,
            _member: member,
            _at: at,
            _open: open,
        };
        s.rekey();
        s
    }))
}

/// What a server says that is shutting down. The label lets drivers repeat writes, too.
fn stopping(text: &str) -> Vec<u8> {
    let label = Build::default().str("0", "RetryableWriteError").end();
    let b =
        Build::default().double("ok", 0.0).str("errmsg", text).int("code", 91).str("codeName", "ShutdownInProgress");
    b.raw(&[b"\x04errorLabels\0", &label[..]].concat()).end()
}

fn hash(parts: &[&[u8]]) -> u64 {
    xxhash_rust::xxh3::xxh3_64(&parts.join(&0u8)).max(2)
}

impl Session {
    async fn talk(&mut self) -> Result<()> {
        loop {
            self.doing.now(Doing::Idle);
            let stops = self.leaving && self.q.app.common.ending.stopping();
            let ending = stops || self.aged;
            if self.leaving && !stops && self.client.rbuf.is_empty() {
                // Drivers open another one.
                return Ok(());
            }
            let n = loop {
                if let Some(n) = length(&self.client.rbuf)?.filter(|n| *n <= self.client.rbuf.len()) {
                    break n;
                }
                let idle = self.q.registered && self.client.rbuf.is_empty();
                self.q.handle.idle_since.store(if idle { now_ms() } else { 0 }, Relaxed);
                self.q.handle.keeps.store(self.q.keeps(), Relaxed);
                // A command on its way to a connection that closes may have run or not, and the driver can't know. So the
                // next one is refused instead. Who sends none for a while has no use for the connection.
                let bye = Duration::from_secs(match self.inside {
                    true => 86_400,
                    // The rest of a result may be asked for here, as long as the server has it.
                    false if !stops && self.may_go_on() => 600,
                    false => 3,
                });
                tokio::select! {
                    biased;
                    _ = tokio::time::sleep(bye), if ending => {
                        self.q.app.common.ending.left(self.q.finishing);
                        return Ok(());
                    }
                    n = self.client.fill() => if n? == 0 { return Ok(()) },
                    n = self.back.fill() => {
                        if n? == 0 {
                            bail!("server closed the connection");
                        }
                        bail!("the server sent something that nobody has asked for");
                    }
                    Some(msg) = self.jobs.recv() => match msg {
                        Job::Aged => {
                            self.aged = true;
                            break 0;
                        }
                        Job::Leave(at) => {
                            self.leaving = true;
                            self.q.asked(at);
                            break 0;
                        }
                        Job::Refresh(job) => {
                            self.q.handle.idle_since.store(0, Relaxed);
                            if let Cmd::Query(c) = &job.cmd {
                                self.q.far = self.is_far(c);
                            }
                            if let Some(behind) = self.q.behind_ms().filter(|_| job.spec.ctx.id == self.q.ctx && idle) {
                                let limit = self.q.app.db_timeout(&self.q.seat.0, Some(&job.spec.digest));
                                let max = self.q.app.cfg.cache.max_result.0 as usize;
                                if let Cmd::Query(c) = &job.cmd {
                                    let mut x = rerun(&mut self.back, c, max, limit.ms).await?;
                                    x.behind_ms = behind;
                                    let _ = job.reply.send(x);
                                }
                            }
                        }
                    }
                }
            };
            if n == 0 {
                continue;
            }
            self.q.handle.idle_since.store(0, Relaxed);
            self.doing.now(Doing::Active);
            let start = self.q.app.cfg.stats.timing.then(Instant::now);
            // Before a key is computed: rules decide who shares results, which is part of the key.
            if self.q.app.policy.load().generation != self.q.generation {
                self.rekey();
            }
            let raw = self.client.rbuf.split_to(n).freeze();
            self.now = match Msg::parse(raw.clone()) {
                Ok(m) => m,
                Err(why) => {
                    let m = Msg { id: wire::i32_at(&raw, 4), ..Default::default() };
                    self.client.send(&m.answer(&failure(17, "ProtocolError", &format!("{why} (FunCache)")))).await?;
                    bail!("{why}");
                }
            };
            self.inside = match self.now.command().key {
                b"commitTransaction" | b"abortTransaction" => false,
                _ => self.now.get("autocommit").is_some_and(|a| !a.yes()),
            };
            if ending && self.goes_elsewhere() {
                let why = if stops {
                    "FunCache is stopping"
                } else {
                    "this connection is older than connection_max_age (FunCache)"
                };
                self.client.send(&self.now.answer(&stopping(why))).await?;
                self.q.app.common.ending.left(self.q.finishing);
                return Ok(());
            }
            self.command(raw).await?;
            if let (Some(source), Some(start)) = (self.q.source.take(), start) {
                self.q.app.reg.t().times.of(source).record(start.elapsed().as_micros() as u64);
            }
        }
    }

    /// FunCache is stopping: can this command run through another connection, with nothing lost?
    fn goes_elsewhere(&self) -> bool {
        let here: [&[u8]; 4] = [b"getMore", b"killCursors", b"commitTransaction", b"abortTransaction"];
        !self.inside && self.now.wants_answer() && !here.contains(&self.now.command().key)
    }

    /// The last command may have left a cursor that can only be used here: with `loadBalanced=true`.
    fn may_go_on(&self) -> bool {
        matches!(self.now.command().key, b"find" | b"aggregate" | b"getMore")
    }

    fn rekey(&mut self) {
        self.about = None;
        self.me = {
            let ip = self.peer.0.map(|a| a.ip().to_string()).unwrap_or_default();
            hash(&[self.user.account.as_bytes(), ip.as_bytes()])
        };
        self.q.rekey(&self.user.account, self.reads, |put| put(b"mongodb"));
    }

    /// The session of the client, in which the current command runs.
    fn session(&self) -> Option<u64> {
        let id = bson::get(self.now.get("lsid")?.doc()?, "id")?;
        Some(hash(&[self.user.account.as_bytes(), id.val]))
    }
    /// Whose writes the current command has to see.
    fn who(&self) -> Vec<u64> {
        self.session().into_iter().chain([self.me]).collect()
    }

    /// Read from a secondary, unless the client has chosen one itself.
    fn set_preference(&mut self) -> bool {
        let pref = self.now.get("$readPreference");
        let of = |p: &bson::Elem| bson::get(p.doc()?, "mode").and_then(|m| m.str().map(String::from));
        if pref.is_some_and(|p| of(&p).is_some_and(|m| !m.starts_with("primary"))) {
            return false;
        }
        let rest = elems(&self.now.body).filter(|e| e.key != b"$readPreference");
        let b = rest.fold(Build::default(), |b, e| b.raw(e.raw));
        let b = b.doc("$readPreference", &Build::default().str("mode", "secondaryPreferred").end());
        match Msg::parse(self.now.with(&b.end())) {
            Ok(m) => self.now = m,
            Err(_) => return false,
        }
        true
    }

    /// See `Core::far`.
    fn is_far(&self, body: &[u8]) -> bool {
        let router = || self.q.server.seen.load().facts.as_ref().is_none_or(|f| f.router);
        bson::get(body, "$readPreference").is_some_and(|p| !shape::primary(&p)) && router()
    }

    async fn answer(&mut self, doc: &[u8]) -> Result<()> {
        if self.now.wants_answer() {
            self.client.send(&self.now.answer(doc)).await?;
        }
        Ok(())
    }

    async fn command(&mut self, raw: Bytes) -> Result<()> {
        let (mut m, mut raw) = (self.now.clone(), raw);
        if login::is_hello(&m) || login::is_login(&m) {
            return self.login(&m).await;
        }
        // Drivers don't know that this port is for secondaries, which answer only those who want that.
        if self.reads && m.old.is_none() && m.get("autocommit").is_none() && self.set_preference() {
            (m, raw) = (self.now.clone(), self.now.raw.clone());
        }
        self.q.far = self.is_far(&m.body);
        let name = m.command();
        if m.old.is_some() {
            let why = "FunCache supports only the protocol since MongoDB 3.6";
            return self.answer(&failure(352, "UnsupportedOpQueryCommand", why)).await;
        }
        if name.key == b"getMore" {
            if let Some(c) = name.int().filter(|c| self.q.app.mongo.cursors.get(*c).is_some()) {
                return self.more(c).await;
            }
        }
        if name.key == b"killCursors" {
            return self.kill(raw).await;
        }
        // The server lets local clients create the first user without a login, and takes the proxy for one.
        if matches!(name.key, b"createUser" | b"createRole")
            && self.user.name.is_empty()
            && self.back.is_local()
            && !(self.client.is_unix() || self.peer.0.is_some_and(|a| a.ip().is_loopback()))
        {
            return self
                .answer(&failure(13, "Unauthorized", "log in first, or connect to the server (FunCache)"))
                .await;
        }
        let text = shape::text(&m);
        let d = self.q.app.reg.digest_of(&text, || shape::shape(&m));
        self.digest = Some(d.clone());
        let inside = m.get("autocommit").is_some_and(|a| !a.yes());
        if inside && m.get("startTransaction").is_some_and(|s| s.yes()) {
            self.session().into_iter().for_each(|s| self.q.app.mongo.writes.begin(s));
        }
        if d.shape.kind == Kind::Select && d.shape.block.is_none() && !inside && m.wants_answer() {
            let directive = shape::directive(&m);
            let mut h = self.q.keyer.clone();
            h.update(if self.q.far { b"F" } else { b"M" });
            shape::canon(&m, &mut h);
            let unknown = d.shape.tables_unknown;
            self.q.since = self.q.app.mongo.writes.floor(&self.who(), &d.shape.tables, unknown);
            let cmd = Cmd::Query(shape::plain(&m).into());
            return query::select(self, &raw, first16(h), &d, directive, cmd).await;
        }
        self.other(raw, d, inside).await
    }

    /// Anything that is not answered from the cache.
    async fn other(&mut self, raw: Bytes, d: Arc<Digest>, inside: bool) -> Result<()> {
        if query::blocked(self, &raw, &d).await? {
            return Ok(());
        }
        if self.reads && d.shape.kind == Kind::Write {
            let why = "this port is for reading only (FunCache)";
            return self.answer(&failure(20, "IllegalOperation", why)).await;
        }
        let key = self.now.command().key.to_vec();
        // Their transaction is not repeated there.
        let query = inside && d.shape.kind == Kind::Select && d.shape.block.is_none();
        if query && self.q.app.mirror.load().as_ref().is_some_and(|m| m.on()) {
            query::mirror(self, true, &d, &Cmd::Query(shape::plain(&self.now).into()), true);
        }
        self.q.count(&d, Err(d.shape.block.filter(|_| !inside).map_or(No::InTransaction, No::Block)));
        // Waits for something that may come or not, or is there to end what others wait for.
        let light = d.shape.kind == Kind::Other;
        if !light {
            self.q.open = inside;
            self.q.wait_for_units(&d).await;
            let go = enter_database(self, &raw, Some(&d), Instant::now()).await;
            self.q.open = false;
            if !go? {
                return Ok(());
            }
        }
        let writes = &self.q.app.clone().mongo.writes;
        let session = self.session();
        let mut wrote: Vec<Option<String>> = vec![];
        if d.shape.kind == Kind::Write {
            wrote.extend(d.shape.tables.iter().cloned().map(Some));
            wrote.extend(d.shape.tables_unknown.then_some(None));
        }
        match session {
            Some(s) if inside && key == b"commitTransaction" => wrote = writes.of(s),
            Some(s) if inside => writes.later(s, &std::mem::take(&mut wrote)),
            _ => {}
        }
        let end = self.q.writes(wrote.clone(), false);
        let finished = end.as_ref().map(|f| f as &(dyn Fn() + Send + Sync));
        if self.now.wants_answer() {
            let x = self.run(&raw, Want { finished, ..Default::default() }).await?;
            let fault = self.fault(&x);
            self.q.ran(&d, &x, fault);
            // CursorNotFound
            if x.error == Some(43) && key == b"getMore" && self.now.command().int().is_some_and(like_ours) {
                self.q.app.mongo.cursors.strange();
            }
            // Not allowed, or no such command: then it has done nothing.
            if matches!(x.error, Some(13 | 59)) {
                wrote.clear();
            }
        } else {
            // Nobody will know whether and when it has happened. So also what was read a moment later does not count.
            let out = self.outgoing(&raw);
            self.back.send(&out).await?;
            finished.into_iter().for_each(|f| f());
            self.q.charge(Work::Pass, 0);
        }
        // Also after an error: a part may have been written.
        let who = self.who();
        for t in wrote {
            writes.wrote(&who, t.as_deref());
            self.q.wrote(t);
        }
        self.q.written();
        Ok(())
    }

    async fn login(&mut self, m: &Msg) -> Result<()> {
        let app = self.q.app.clone();
        let Some((u, answer)) = login::step(&app, &mut self.client, &mut self.back, m, self.peer, self.reads).await?
        else {
            return Ok(());
        };
        if u != self.user {
            match app.seat(&u.name) {
                Ok(s) => self.q.seat = s,
                Err(_) => bail!("user {:?} is suspended or has too many connections", u.name),
            }
            self.q.user = u.name.clone();
            app.conn_ids.get(&self.q.id).iter().for_each(|o| *o.user.lock() = u.name.clone());
            self.user = u;
            self.q.forget_writes();
            self.rekey();
        }
        Ok(self.client.send(&answer).await?)
    }

    /// What the server gets: without what the proxy does not do, and with the time limit.
    fn outgoing(&self, raw: &Bytes) -> Bytes {
        let m = &self.now;
        let own = m.get("maxTimeMS").and_then(|e| e.int()).filter(|n| *n > 0).map(|n| n as u64);
        let RunLimit { ms, exact } = self.limit;
        let set = (ms > 0 || exact) && (exact || own.is_none_or(|o| o > ms)) && own != Some(ms);
        if !set && !m.special() {
            return raw.clone();
        }
        let all = elems(&m.body).filter(|e| !(set && e.key == b"maxTimeMS"));
        let b = all.fold(Build::default(), |b, e| b.raw(e.raw));
        m.with(&if set { b.long("maxTimeMS", ms as i64) } else { b }.end())
    }

    /// The next part of a result whose cursor has a number from us.
    async fn more(&mut self, id: i64) -> Result<()> {
        let app = self.q.app.clone();
        let all = &app.mongo.cursors;
        let gone = || failure(43, "CursorNotFound", &format!("cursor id {id} not found"));
        let Some(c) = all.get(id).filter(|c| c.user == self.user.account) else { return self.answer(&gone()).await };
        let mut last = false;
        let part = match &mut *c.source.lock() {
            Source::Memory { entry, plain, at } => {
                let all: &[u8] = plain.as_deref().unwrap_or(entry.kept_wire());
                let Some(doc) = bson::docs(&all[*at..]).next() else { return Err(anyhow!("malformed result")) };
                *at += doc.len();
                last = *at >= all.len();
                Ok(self.now.answer(&numbered(doc, if last { 0 } else { id })))
            }
            Source::Server { id, server, .. } => Err((*id, server.clone())),
        };
        self.digest = Some(c.digest.clone());
        let (real, server) = match part {
            Ok(b) => {
                if last {
                    all.remove(id);
                }
                self.q.source = Some(From::Local);
                add(&app.reg.t().bytes[From::Local as usize], b.len() as u64);
                add(&self.q.seat.0.u().sent_bytes, b.len() as u64);
                self.q.charge(Work::Local, b.len() as u64);
                return Ok(self.client.send(&b).await?);
            }
            Err(x) => x,
        };
        if !Arc::ptr_eq(&server, &self.q.server) {
            // The cursor ended with the connections to that server, or will soon.
            all.remove(id);
            return self.answer(&gone()).await;
        }
        let rest = elems(&self.now.body).skip(1).fold(Build::default().long("getMore", real), |b, e| b.raw(e.raw));
        let out = self.now.with(&rest.end());
        let max = app.cfg.cache.max_result.0 as usize;
        let keep = match &*c.source.lock() {
            Source::Server { parts: Some(p), .. } => max.saturating_sub(p.docs.len()),
            _ => 0,
        };
        let mut over = false;
        let mut too_large = || over = true;
        let want = Want { keep, too_large: Some(&mut too_large), ..Default::default() };
        let (mut next, mut whole) = (None, None);
        let x = exchange(&mut self.back, &mut self.client, &out, want, |b, x| {
            let s = said(&b[wire::HEAD + 5..]);
            patch(b, id);
            next = Some(s.cursor);
            // Before the client can ask for the next part.
            let mut source = c.source.lock();
            let Source::Server { parts, .. } = &mut *source else { return };
            let good = x.wire.as_ref().filter(|_| x.error.is_none());
            match (parts.as_mut(), good) {
                (Some(p), Some(w)) => {
                    p.docs.extend_from_slice(&numbered(w, 0));
                    p.us += x.us;
                    all.held.fetch_add(w.len() as u64, Relaxed);
                    p.left = p.left.saturating_sub(s.count);
                    if s.cursor == 0 || p.left == 0 {
                        whole = all.drop_parts(parts);
                    }
                }
                _ => drop(all.drop_parts(parts)),
            }
        })
        .await?;
        if over {
            if let Source::Server { parts, .. } = &mut *c.source.lock() {
                c.digest.not_cacheable.fetch_add(1, Relaxed);
                all.drop_parts(parts);
            }
        }
        // Long answers are not looked at. If that was the last part, the cursor is forgotten after a while.
        if next == Some(0) || x.error.is_some() {
            all.remove(id);
        }
        whole.into_iter().for_each(|p| store(&app, p));
        app.reg.backend(&c.digest, x.us, x.bytes, x.error.is_some());
        add(&app.reg.t().bytes[From::Miss as usize], x.bytes);
        add(&self.q.seat.0.u().backend_us, x.us);
        add(&self.q.seat.0.u().sent_bytes, x.bytes);
        self.q.charge(Work::Fill, x.bytes);
        if x.client_lost {
            bail!("client connection lost");
        }
        Ok(())
    }

    async fn kill(&mut self, raw: Bytes) -> Result<()> {
        let app = self.q.app.clone();
        let m = self.now.clone();
        let (mut theirs, mut ours) = (vec![], vec![]);
        for id in m.get("cursors").and_then(|c| c.array()).iter().flat_map(|a| elems(a)).filter_map(|e| e.int()) {
            match app.mongo.cursors.get(id) {
                Some(c) if c.user == self.user.account => {
                    app.mongo.cursors.remove(id);
                    ours.push(id);
                    if let Source::Server { id, .. } = &*c.source.lock() {
                        theirs.push(*id);
                    }
                }
                _ => theirs.push(id),
            }
        }
        if ours.is_empty() {
            let d = app.reg.digest_of(&shape::text(&m), || shape::shape(&m));
            return self.other(raw, d, false).await;
        }
        if !theirs.is_empty() {
            let rest = elems(&m.body).filter(|e| !matches!(e.key, b"cursors" | b"comment"));
            let b = rest.fold(Build::default(), |b, e| b.raw(e.raw)).array("cursors", theirs.into_iter());
            if let Err(e) = ask(&mut self.back, &b.end()).await {
                tracing::debug!("killCursors: {e:#}");
            }
        }
        let none = || [].into_iter();
        let b = Build::default().array("cursorsKilled", ours.into_iter()).array("cursorsNotFound", none());
        self.answer(&b.array("cursorsAlive", none()).array("cursorsUnknown", none()).double("ok", 1.0).end()).await
    }
}

/// The document with this number of the cursor.
fn numbered(doc: &[u8], id: i64) -> Vec<u8> {
    let mut d = doc.to_vec();
    let at = said(doc).cursor_at;
    if at > 0 {
        d[at..at + 8].copy_from_slice(&id.to_le_bytes());
    }
    d
}

/// Write our number over that of the server, in a whole answer. Returns that of the server.
fn patch(b: &mut [u8], ours: i64) -> i64 {
    let doc = &mut b[wire::HEAD + 5..];
    let s = said(doc);
    if s.cursor != 0 {
        doc[s.cursor_at..s.cursor_at + 8].copy_from_slice(&ours.to_le_bytes());
    }
    s.cursor
}

impl Protocol for Session {
    fn q(&mut self) -> &mut Core {
        &mut self.q
    }
    fn fit(&self) -> bool {
        true
    }
    fn whole(_: &Bytes) -> bool {
        true
    }
    fn about(&mut self) -> Arc<Ctx> {
        let q = &self.q;
        let new = || {
            q.app.ctxs.get(Ctx {
                id: q.ctx,
                user: q.user.clone(),
                db: String::new(),
                charset: 0,
                caps: 0,
                set_log: vec![],
                replayable: true,
                stats: q.app.reg.stripes.clone(),
                tenant: q.seat.0.clone(),
            })
        };
        self.about.get_or_insert_with(new).clone()
    }
    fn fault(&self, x: &Exec) -> Option<Fault> {
        x.error.map(|e| match e {
            50 if self.limit.ms > 0 => Fault::TimeLimit,
            // Time limits, conflicts, changes of roles, and what the network does.
            6
            | 7
            | 43
            | 50
            | 63
            | 64
            | 84
            | 89
            | 91
            | 112
            | 133
            | 134
            | 189
            | 202
            | 237
            | 246
            | 251
            | 262
            | 290
            | 317
            | 358
            | 384
            | 9001
            | 10058
            | 10107
            | 11600..=11602
            | 13388
            | 13435
            | 13436 => Fault::Interrupted,
            _ => Fault::Other,
        })
    }
    async fn limit_time(&mut self, limit: RunLimit) -> Result<()> {
        self.limit = limit;
        Ok(())
    }
    async fn client_input(&mut self) -> std::io::Result<usize> {
        self.client.fill().await
    }
    async fn run(&mut self, f: &Bytes, w: Want<'_>) -> Result<Exec> {
        let out = self.outgoing(f);
        let (app, keep) = (self.q.app.clone(), w.keep > 0);
        let (user, server) = (self.user.account.clone(), self.q.server.clone());
        let digest = self.digest.clone();
        let started = &mut self.started;
        *started = None;
        let limit = self.now.get("limit").and_then(|l| l.int()).filter(|l| *l > 0).map_or(u64::MAX, |l| l as u64);
        let r = exchange(&mut self.back, &mut self.client, &out, w, |b, x| {
            let Some(digest) = digest.filter(|_| keep && x.error.is_none()) else { return };
            let s = said(&b[wire::HEAD + 5..]);
            if s.cursor == 0 {
                return;
            }
            if s.count >= limit {
                x.wire = x.wire.take().map(|w| numbered(&w, 0).into());
                return;
            }
            // More to come. What is there so far is no result.
            x.unfinished = true;
            let Some(w) = x.wire.take() else { return };
            let all = &app.mongo.cursors;
            if all.held.load(Relaxed) > app.cfg.cache.local_size.0 / 16 {
                return;
            }
            let parts = Parts { docs: numbered(&w, 0), us: x.us, load: 0.0, left: limit - s.count, plan: None };
            let n = parts.docs.len() as u64;
            if let Some(id) = all.add(&user, digest, Source::Server { id: s.cursor, server, parts: Some(parts) }) {
                all.held.fetch_add(n, Relaxed);
                patch(b, id);
                *started = Some(id);
            }
        })
        .await;
        self.limit = RunLimit::default();
        r
    }
    fn later(&mut self, l: Later) {
        let Some(c) = self.started.take().and_then(|id| self.q.app.mongo.cursors.get(id)) else { return };
        if let Source::Server { parts: Some(p), .. } = &mut *c.source.lock() {
            p.plan = Some(Plan {
                key: l.key,
                spec: l.spec,
                cmd: l.cmd,
                created: l.from.0,
                pos: l.from.1,
                ttl_ms: l.ttl_ms,
                client_run: l.started,
                prefetch: l.prefetch,
            });
            p.load = l.load;
        }
    }
    async fn send(&mut self, b: &Bytes) -> Result<()> {
        self.answer(b).await
    }
    async fn send_entry(&mut self, e: &Entry) -> Result<()> {
        bail!("{} bytes without their owner", e.len())
    }
    async fn send_shared(&mut self, e: &Arc<Entry>) -> Result<()> {
        let all = e.plain();
        let first = bson::docs(&all).next().ok_or_else(|| anyhow!("malformed result"))?;
        if first.len() == all.len() {
            return self.answer(first).await;
        }
        let plain = e.packed().then(|| Bytes::copy_from_slice(&all));
        let source = Source::Memory { entry: e.clone(), plain, at: first.len() };
        match self.q.app.mongo.cursors.add(&self.user.account, e.spec.digest.clone(), source) {
            Some(id) => self.answer(&numbered(first, id)).await,
            None => self.answer(&failure(50, "MaxTimeMSExpired", "too many open cursors (FunCache)")).await,
        }
    }
    async fn refuse(&mut self, _: &Bytes, no: Refusal, why: &str) -> Result<()> {
        // Not one of the codes that make drivers try again at once.
        let doc = match no {
            Refusal::Blocked => failure(13, "Unauthorized", why),
            Refusal::Limit => failure(50, "MaxTimeMSExpired", why),
        };
        self.answer(&doc).await
    }
}
