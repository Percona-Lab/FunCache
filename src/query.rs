//! The life of a query that may come from the cache, whatever the protocol of the client.

use crate::app::{Acquired, App, Handle};
use crate::cache::{Cmd, Ctx, Entry, Join, Key, Outcome, Spec, Stored, Times, wait};
use crate::dbload::{Held, Late, Slot, Waited};
use crate::invalidate::Old;
use crate::keys::Pin;
use crate::limit::Stage;
use crate::limiter::Work;
use crate::mirror::{Begin, Offer, Skip, Trx};
use crate::mysql::backend::{Exec, Want};
use crate::pgsql::names::Names;
use crate::policy::{Grant, InTransaction, Mins, No, Policy, Reads, RunLimit};
use crate::prefetch::{insert, storable};
use crate::sql::{Block, Directive, Hints};
use crate::stats::{Digest, SOURCE_NAMES, Source, TTLS_MS, add, inc, now_ms};
use crate::tenants::Seat;
use crate::topology::Server;
use crate::trace::{Event, Note};
use anyhow::{Result, bail};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

/// Why the server did not finish a query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Fault {
    /// The time limit that FunCache has set.
    TimeLimit,
    /// Something else that says nothing about the query itself.
    Interrupted,
    Other,
}

/// Why FunCache does not run a query.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Refusal {
    /// Over a limit.
    Limit,
    /// By a rule.
    Blocked,
}

/// What is known about a result when its first part has come. See `Exec::unfinished`.
pub struct Later {
    pub key: Key,
    pub spec: Arc<Spec>,
    pub cmd: Cmd,
    /// When its query started, and the position in the log.
    pub from: (u64, u64),
    pub ttl_ms: u64,
    pub started: u64,
    pub load: f32,
    pub prefetch: Option<bool>,
}

/// A session of a client, for what depends on the protocol.
pub trait Protocol {
    fn q(&mut self) -> &mut Core;
    /// Can the text of queries be understood, with the character set of the session?
    fn fit(&self) -> bool;
    /// Can the query be repeated in another session, whatever its result is?
    fn repeatable(&self) -> bool {
        self.fit()
    }
    /// PostgreSQL: does the current query belong to a prepared statement with a name?
    fn named(&self) -> bool {
        false
    }
    /// Is this all of the query? Very large ones come in parts.
    fn whole(frame: &Bytes) -> bool;
    /// What it takes to run queries of this session again.
    fn about(&mut self) -> Arc<Ctx>;
    fn fault(&self, x: &Exec) -> Option<Fault>;
    /// Let the server end queries after this time.
    async fn limit_time(&mut self, limit: RunLimit) -> Result<()>;
    /// Let the server report only changes of the session that matter. See `Exec::unexplained`.
    async fn only_changes(&mut self) -> Result<()> {
        Ok(())
    }
    /// Wait until the client sends something, or closes the connection: 0. Cancel-safe.
    async fn client_input(&mut self) -> std::io::Result<usize>;
    /// Run a query on the server and pass the response to the client.
    async fn run(&mut self, frame: &Bytes, want: Want<'_>) -> Result<Exec>;
    async fn send(&mut self, response: &Bytes) -> Result<()>;
    async fn send_entry(&mut self, e: &Entry) -> Result<()>;
    /// The same for a protocol that may need the result for longer.
    async fn send_shared(&mut self, e: &Arc<Entry>) -> Result<()> {
        self.send_entry(e).await
    }
    /// The result comes in several parts, and the client has to ask for the others: how to store it then.
    fn later(&mut self, _: Later) {}
    /// An error instead of a result.
    async fn refuse(&mut self, frame: &Bytes, no: Refusal, why: &str) -> Result<()>;
}

/// What sessions of all protocols have.
pub struct Core {
    pub app: Arc<App>,
    pub server: Arc<Server>,
    pub user: String,
    pub db: String,
    pub seat: Seat,
    pub id: u32,
    pub handle: Arc<Handle>,
    /// Available for refreshes.
    pub registered: bool,

    /// In a transaction.
    pub open: bool,
    pub autocommit: bool,
    /// The session is in a state the proxy cannot describe, so nothing is cached.
    pub opaque: bool,
    pub locked: bool,
    /// See `Shape::keeps`.
    keeps: bool,
    /// It was asked to end, and had something to finish first.
    pub finishing: bool,
    pub temp: HashSet<String>,
    /// When this session last wrote to a table.
    wrote: HashMap<String, u64>,
    wrote_all: u64,
    /// Written in the open transaction; stamped again when it ends.
    pending: Vec<Option<String>>,
    trx_wrote: bool,
    /// Will be written by the statement that runs now. If the connection breaks, nobody knows whether it was.
    writing: Vec<Option<String>>,

    /// Hash of everything in the state of the session that changes results.
    pub ctx: u128,
    /// Start of the keys: the same, but with the group if users share results.
    pub keyer: blake3::Hasher,
    pub generation: u64,
    /// `Changes::lost` when the privileges of this session were compared last.
    pub lost: u64,
    /// The user has lost privileges since the login, which the session may still have. So it shares results only with
    /// others from the same period.
    pub outdated: Option<u64>,
    pub policy: Arc<Policy>,
    /// How PostgreSQL finds tables and functions.
    names: Option<Names>,
    /// With the comment that the query had.
    plans: HashMap<u64, (Option<Directive>, Plan)>,
    /// Names mean something else than in SQL.
    pub mongodb: bool,
    /// MongoDB: `mongos` reads this from a secondary, and nobody knows how far that one is behind.
    pub far: bool,
    /// Results must be newer than this, for reasons that the protocol knows.
    pub since: u64,
    /// What the session has set for all its queries. Not part of the keys: the results are the same.
    hint: Option<Directive>,

    /// Taken from the limits for the current query, before its cost is known.
    guess: u64,
    /// What the current query holds of the limits of the database, for the user and the group.
    held: Vec<Held>,
    /// The same of the limit for its pattern.
    slot: Option<Slot>,
    /// For statistics: where the current answer came from, and why it could not come from the cache.
    pub source: Option<Source>,
    why: Option<usize>,
    /// The current query is recorded.
    note: Option<Note>,
    /// The current query is to be mirrored if it runs on the database.
    offer: Option<Offer>,
    /// The open transaction, as it is mirrored.
    pub mirrored: Option<Trx>,
    /// Isolation level that the client has set for the next transaction, and for all of its session.
    pub levels: [Option<&'static str>; 2],
}

#[derive(Clone)]
struct Plan {
    grant: Result<Grant, No>,
    reads: Reads,
    mins: Mins,
}

/// A statement that may be answered from the cache.
struct Request<'a> {
    frame: &'a Bytes,
    key: Key,
    digest: &'a Arc<Digest>,
    directive: Option<Directive>,
    plan: Plan,
    cmd: Cmd,
    since: Instant,
}

/// Counts a session for its server.
pub struct Placed(pub Arc<Server>);
impl Placed {
    pub fn new(s: Arc<Server>) -> Self {
        s.sessions.fetch_add(1, Relaxed);
        Placed(s)
    }
}
impl Drop for Placed {
    fn drop(&mut self) {
        self.0.sessions.fetch_sub(1, Relaxed);
    }
}

/// Counts a session for its server group.
pub struct Member(pub Arc<App>);
impl Member {
    pub fn new(app: Arc<App>) -> Self {
        inc(&app.reg.t().connections);
        inc(&app.reg.open);
        Member(app)
    }
    /// Too many, this one included?
    pub fn full(&self) -> bool {
        let r = &self.0;
        let n = r.reg.open.load(Relaxed) + r.elsewhere.load(Relaxed);
        let full = crate::limit::at(Stage::Full)
            || r.reg.open.load(Relaxed) > r.cfg.max_connections as u64
            || r.quota.load().max_connections.is_some_and(|m| n > m as u64);
        if !full {
            r.reg.peak.see(n);
        }
        full
    }
}
impl Drop for Member {
    fn drop(&mut self) {
        self.0.reg.open.fetch_sub(1, Relaxed);
    }
}

impl Drop for Core {
    fn drop(&mut self) {
        // The transaction may have ended before the connection did.
        let all = std::mem::take(&mut self.pending).into_iter().chain(std::mem::take(&mut self.writing));
        all.for_each(|t| self.app.changes.wrote(t.as_deref()));
    }
}

impl Core {
    pub fn new(
        app: Arc<App>,
        server: Arc<Server>,
        user: String,
        db: String,
        seat: Seat,
        id: u32,
        handle: Handle,
    ) -> Self {
        Core {
            policy: app.policy.load_full(),
            app,
            server,
            user,
            db,
            seat,
            id,
            handle: Arc::new(handle),
            registered: false,
            open: false,
            autocommit: true,
            opaque: false,
            locked: false,
            keeps: false,
            finishing: false,
            temp: HashSet::new(),
            wrote: HashMap::new(),
            wrote_all: 0,
            pending: vec![],
            trx_wrote: false,
            writing: vec![],
            ctx: 0,
            keyer: blake3::Hasher::new(),
            generation: 0,
            lost: 0,
            outdated: None,
            names: None,
            plans: HashMap::new(),
            mongodb: false,
            far: false,
            since: 0,
            hint: None,
            guess: 0,
            held: vec![],
            slot: None,
            source: None,
            why: None,
            note: None,
            offer: None,
            mirrored: None,
            levels: [None; 2],
        }
    }

    /// Recompute everything derived from the state of the session and the rules. `state` is that of the protocol.
    pub fn rekey(&mut self, account: &str, reads: bool, state: impl FnOnce(&mut dyn FnMut(&[u8]))) {
        self.unregister();
        self.policy = self.app.policy.load_full();
        self.generation = self.policy.generation;
        self.plans.clear();
        let mut h = blake3::Hasher::new();
        let mut put = |b: &[u8]| {
            h.update(&(b.len() as u32).to_le_bytes());
            h.update(b);
        };
        put(b"funcache-1");
        put(self.app.cfg.cluster.as_bytes());
        put(self.db.as_bytes());
        state(&mut put);
        if reads && !self.app.cfg.reads.share_results {
            put(b"replica");
        }
        if let Some(p) = self.outdated {
            put(b"outdated");
            put(&p.to_le_bytes());
        }
        put(b"");
        let mut ctx = h.clone();
        ctx.update(account.as_bytes());
        self.ctx = first16(ctx);
        let (tag, scope) = match self.policy.group(&self.user) {
            Some(g) => (b"g", g),
            None => (b"u", account),
        };
        h.update(tag);
        h.update(&(scope.len() as u32).to_le_bytes());
        h.update(scope.as_bytes());
        self.keyer = h;
    }

    pub fn hint(&self) -> Option<Directive> {
        self.hint
    }
    pub fn set_hint(&mut self, h: Option<Directive>) {
        if self.hint != h {
            self.hint = h;
            self.plans.clear();
        }
    }

    /// After a reset of the session or another login.
    pub fn clear(&mut self) {
        self.set_hint(None);
        self.opaque = false;
        self.locked = false;
        self.keeps = false;
        (self.mirrored, self.levels) = (None, [None; 2]);
        self.temp.clear();
        self.trx_wrote = false;
        // Ending the transaction rolled it back, so nothing pending became visible.
        self.pending.clear();
    }
    /// Another user has logged in.
    pub fn forget_writes(&mut self) {
        self.wrote.clear();
    }

    pub fn planned(&self, d: &Digest) -> bool {
        self.plans.contains_key(&d.id)
    }
    /// Has this session changed anything?
    pub fn has_written(&self) -> bool {
        self.wrote_all > 0 || !self.wrote.is_empty()
    }
    /// Names mean something else now.
    pub fn set_names(&mut self, n: Names) {
        self.names = Some(n);
        self.plans.clear();
    }

    /// Does the user not share results with others?
    fn alone(&self) -> bool {
        self.policy.group(&self.user).is_none()
    }

    /// Make this session available for refreshes. Done only once it uses cached queries.
    fn register(&mut self) {
        if !self.registered {
            self.registered = true;
            self.app.sessions.entry(self.ctx).or_default().insert(self.id as u64, self.handle.clone());
        }
    }

    /// Does the server forget something with this session?
    pub fn keeps(&self) -> bool {
        self.opaque || self.keeps || !self.temp.is_empty()
    }
    /// Asked to end, some time ago.
    pub fn asked(&mut self, at: Instant) {
        self.finishing = self.open || self.locked || at.elapsed() > crate::drain::BUSY;
    }

    pub fn unregister(&mut self) {
        if std::mem::take(&mut self.registered) {
            if let Some(mut m) = self.app.sessions.get_mut(&self.ctx) {
                m.remove(&(self.id as u64));
            }
            self.app.sessions.remove_if(&self.ctx, |_, m| m.is_empty());
        }
    }

    /// How old the data of this session's server can be. None = unknown.
    pub fn behind_ms(&self) -> Option<u64> {
        if self.far && self.app.changes.ends_results() {
            return None;
        }
        self.app.backend.behind_ms(&self.server)
    }

    fn stamp(&mut self, table: Option<String>) {
        let now = now_ms();
        match table {
            Some(t) if self.wrote.len() < 500 => drop(self.wrote.insert(t, now)),
            _ => {
                self.wrote.clear();
                self.wrote_all = now;
            }
        }
    }
    /// A statement has written to this table; None = to any.
    pub fn wrote(&mut self, table: Option<String>) {
        self.app.reg.stripes.trace.changed(table.as_deref().unwrap_or("*"), true);
        self.stamp(table.clone());
        if self.open {
            self.trx_wrote = true;
            self.pending.push(table);
        } else {
            self.app.changes.wrote(table.as_deref());
        }
    }
    /// Before a statement that writes to these tables, or that may end a transaction. What it returns is for the moment
    /// when the server has finished: the results of others end before the client knows of its success, so that
    /// whatever it does next sees the new data, on any connection. `plain`: does not end a transaction.
    pub fn writes(&mut self, tables: Vec<Option<String>>, plain: bool) -> Option<impl Fn() + Send + Sync + use<>> {
        if !self.app.changes.writes() {
            return None;
        }
        self.writing = tables;
        if self.open && plain || self.writing.is_empty() && self.pending.is_empty() {
            return None;
        }
        let (app, all) = (self.app.clone(), [&self.pending[..], &self.writing].concat());
        Some(move || all.iter().for_each(|t| app.changes.stamp(t.as_deref())))
    }
    /// Written, but not finished.
    pub fn unfinished(&self) -> std::collections::BTreeSet<Option<String>> {
        self.pending.iter().chain(&self.writing).cloned().collect()
    }
    /// The answer has come, and `wrote` was told.
    pub fn written(&mut self) {
        self.writing.clear();
    }
    /// The server has told the state of the transaction.
    pub fn transaction(&mut self, open: bool, autocommit: bool) {
        (self.open, self.autocommit) = (open, autocommit);
        if !open {
            self.mirrored = None;
            self.trx_wrote = false;
            if !self.pending.is_empty() {
                let p = std::mem::take(&mut self.pending);
                for t in p {
                    self.app.changes.wrote(t.as_deref());
                    self.stamp(t);
                }
            }
        }
    }

    fn plan(&mut self, d: &Digest, dir: Option<Directive>) -> Plan {
        if let Some((_, p)) = self.plans.get(&d.id).filter(|p| p.0 == dir) {
            return p.clone();
        }
        let user = &self.user;
        let reads = match &self.names {
            Some(n) => n.reads(d, &self.db),
            None if self.mongodb => Reads::mongodb(d),
            None => Reads::new(d, &self.db),
        };
        let hints = Hints { comment: dir, session: self.hint };
        let mut mins = self.policy.mins(user, d, &reads, hints, self.app.changes.min_ttl());
        // Who writes to what is behind a view does not name the view.
        mins.unknown |= self.app.changes.writes() && reads.derived;
        let p = Plan { grant: self.policy.decide(user, &reads, d, hints), mins, reads };
        if self.plans.len() > 1000 {
            self.plans.clear();
        }
        self.plans.insert(d.id, (dir, p.clone()));
        p
    }

    fn uses_temp(&self, d: &Digest) -> bool {
        !self.temp.is_empty() && d.shape.tables.iter().any(|t| self.temp.contains(t.rsplit('.').next().unwrap_or(t)))
    }

    /// The current query runs on the database now.
    fn runs(&mut self) {
        if let Some(o) = self.offer.take() {
            self.give(o);
        }
    }
    fn give(&mut self, o: Offer) {
        let Some(m) = self.app.mirror.load_full() else { return };
        // With autocommit = 0, or if mirroring was switched on in the middle of it.
        if self.mirrored.is_none() && m.transactions() && (self.open || !self.autocommit) {
            self.mirrored = self.start_there(o.ctx.clone(), None, false);
        }
        m.send(o, self.mirrored.as_ref());
    }
    /// The client starts a transaction.
    pub fn start_there(&mut self, ctx: Arc<Ctx>, digest: Option<Arc<Digest>>, snapshot: bool) -> Option<Trx> {
        let level = self.levels[0].take().or(self.levels[1]);
        let m = self
            .app
            .mirror
            .load_full()
            .filter(|m| m.on() && m.transactions() && ctx.replayable && (!self.opaque || self.names.is_some()))?;
        Some(m.begin(Begin { ctx, digest, snapshot, level }))
    }

    /// Can this session use cached results for the query right now?
    fn allowed(&self, d: &Digest) -> Result<(), No> {
        if self.opaque || self.locked || self.uses_temp(d) {
            return Err(No::SessionState);
        }
        if self.open || !self.autocommit {
            let u = self.policy.rules.users.get(&self.user).and_then(|u| u.in_transaction);
            if u.unwrap_or(self.app.cfg.cache.in_transaction) == InTransaction::Never || self.trx_wrote {
                return Err(No::InTransaction);
            }
        }
        Ok(())
    }

    /// Results must be newer than this: flushes and the session's own writes.
    fn floor(&self, d: &Digest, reads: &Reads) -> u64 {
        let tables = &reads.tables;
        let mut t = self.policy.flushed_at(&d.id_text, tables);
        if self.app.cfg.cache.read_your_writes {
            t = t.max(self.wrote_all).max(self.since);
            if !self.wrote.is_empty() {
                t = if reads.unknown || reads.derived {
                    t.max(self.wrote.values().copied().max().unwrap_or(0))
                } else {
                    tables.iter().filter_map(|x| self.wrote.get(x)).copied().fold(t, u64::max)
                };
            }
        }
        t
    }

    /// Before a query: wait if the user or the server group has used up its request units.
    /// Not in a transaction or with locked tables, where others may be waiting for this session.
    pub async fn wait_for_units(&mut self, d: &Digest) {
        let (mine, group) = (&self.seat.0.limit, &self.app.limit);
        if !mine.on() && !group.on() || self.locked || self.open {
            return;
        }
        // At least an answer from memory, as large as others of this pattern. The rest is settled at the end.
        let bytes = d.c.bytes.load(Relaxed).checked_div(d.c.backend_calls.load(Relaxed)).unwrap_or(0);
        let guess = Work::Local.cost(bytes);
        let waited =
            [mine.take(guess, None).await, group.take(guess, None).await].into_iter().flatten().sum::<Duration>();
        self.guess = guess;
        // Less than that is not a limit, only the time to ask FoundationDB.
        if waited >= Duration::from_millis(10) {
            let us = waited.as_micros() as u64;
            let (t, u) = (self.app.reg.t(), self.seat.0.u());
            inc(&t.waited);
            add(&t.waited_us, us);
            inc(&u.waited);
            add(&u.waited_us, us);
        }
    }

    /// For the recording: why there was no answer in local memory.
    fn remark(&mut self, why: &'static str) {
        if let Some(n) = &mut self.note {
            n.why = why;
        }
    }

    pub fn charge(&mut self, w: Work, bytes: u64) {
        let guess = std::mem::take(&mut self.guess);
        self.app.charge(&self.seat.0, guess, w.cost(bytes));
    }

    pub fn count(&mut self, d: &Digest, r: Result<(), No>) {
        let t = self.app.reg.t();
        inc(&t.queries);
        inc(&self.seat.0.u().queries);
        inc(&d.c.calls);
        let now = now_ms();
        if d.last_seen.load(Relaxed) != now {
            d.last_seen.store(now, Relaxed);
        }
        self.source = Some(Source::Miss);
        self.why = None;
        if let Err(no) = r {
            self.keeps |= d.shape.keeps;
            inc(&t.bypass);
            inc(&t.not_cached[no.index()]);
            self.source = Some(Source::Direct);
            self.why = Some(no.index());
            let mut last = d.last_no.lock();
            if *last != Some(no) {
                *last = Some(no);
            }
        }
    }

    /// A result was there, but outdated.
    fn count_old(&self, d: &Digest, tables: &[String], why: Option<Old>) {
        let t = self.app.reg.t();
        match why {
            Some(Old::Changed(age, table)) => {
                inc(&t.changed);
                inc(&d.c.changed);
                for i in (0..TTLS_MS.len()).filter(|i| age < TTLS_MS[*i]) {
                    inc(&t.changed_age[i]);
                    inc(&d.c.changed_age[i]);
                }
                table.into_iter().for_each(|i| self.app.changes.spoiled(&tables[i]));
            }
            Some(Old::Unconfirmed) => inc(&t.unconfirmed),
            Some(Old::Revoked) | None => {}
        }
    }

    /// The server ran a query for the client.
    pub fn ran(&mut self, d: &Digest, x: &Exec, fault: Option<Fault>) {
        self.held.drain(..).for_each(|h| h.done(x.us));
        self.slot = None;
        if fault == Some(Fault::TimeLimit) {
            [&self.app.reg.t().db_timed_out, &self.seat.0.u().db_timed_out].into_iter().for_each(inc);
        } else if (self.seat.0.db.overran(x.us) || self.app.db.overran(x.us))
            && self.policy.query(d).is_none_or(|q| q.database_timeout.is_none())
        {
            [&self.app.reg.t().db_overran, &self.seat.0.u().db_overran].into_iter().for_each(inc);
        }
        self.charge(if self.why.is_some() { Work::Pass } else { Work::Fill }, x.bytes);
        self.app.reg.backend(d, x.us, x.bytes, x.error.is_some());
        if let Some(n) = &mut self.note {
            (n.db_us, n.bytes) = (n.db_us + x.us, x.bytes);
        }
        let t = self.app.reg.t();
        let source = if let Some(i) = self.why {
            add(&t.not_cached_us[i], x.us);
            Source::Direct
        } else {
            Source::Miss
        };
        add(&t.bytes[source as usize], x.bytes);
        add(&self.seat.0.u().backend_us, x.us);
        add(&self.seat.0.u().sent_bytes, x.bytes);
    }

    /// Count an answer that did not need the server.
    fn served(&mut self, d: &Digest, source: Source, bytes: usize, saved_us: u64) {
        self.source = Some(source);
        if let Some(n) = &mut self.note {
            n.bytes = bytes as u64;
        }
        let t = self.app.reg.t();
        let (all, one) = match source {
            Source::Local => (&t.hit_local, &d.c.hit_local),
            Source::Shared => (&t.hit_shared, &d.c.hit_shared),
            Source::Waited => (&t.coalesced, &d.c.coalesced),
            Source::Miss | Source::Direct => return,
        };
        let work = if let Source::Shared = source { Work::Shared } else { Work::Local };
        inc(all);
        inc(one);
        add(&t.bytes[source as usize], bytes as u64);
        add(&t.saved_us, saved_us);
        let u = self.seat.0.u();
        inc(&u.from_cache);
        add(&u.saved_us, saved_us);
        add(&u.sent_bytes, bytes as u64);
        add(&d.c.saved_us, saved_us);
        self.charge(work, bytes as u64);
    }
}

pub async fn select<P: Protocol>(
    s: &mut P,
    f: &Bytes,
    key: Key,
    d: &Arc<Digest>,
    directive: Option<Directive>,
    cmd: Cmd,
) -> Result<()> {
    let fit = s.fit();
    let q = s.q();
    let plan = q.plan(d, directive);
    let ok = plan.grant.map(drop).and_then(|_| if fit { q.allowed(d) } else { Err(No::SessionState) });
    if plan.grant == Err(No::Blocked) {
        return blocked(s, f, d).await.map(drop);
    }
    let q = s.q();
    q.count(d, ok);
    let run = q.app.reg.stripes.trace.follows(key);
    q.note = run.is_some().then(|| Note { since: Instant::now(), why: "", us: 0, db_us: 0, bytes: 0 });
    q.wait_for_units(d).await;
    if q.app.mirror.load().as_ref().is_some_and(|m| m.on()) {
        mirror(s, P::whole(f), d, &cmd, false);
    }
    let since = Instant::now();
    let r = if ok.is_err() || !P::whole(f) {
        direct(s, f, key, d, since).await
    } else {
        cached(s, Request { frame: f, key, digest: d, directive, plan, cmd, since }).await
    };
    let q = s.q();
    q.offer = None;
    if let (Some(run), Some(mut note), Some(source)) = (run, q.note.take(), q.source) {
        let why = q.why.map_or(note.why.into(), |i| No::ALL[i].name().into());
        note.us = note.since.elapsed().as_micros() as u64;
        run.add(Event::Query {
            key,
            digest: d.clone(),
            user: q.seat.0.clone(),
            note,
            why,
            source: SOURCE_NAMES[source as usize],
        });
    }
    r
}

/// Give the query to the mirror, now or when it turns out that it runs on the database. `ran`: it has done that.
pub fn mirror<P: Protocol>(s: &mut P, whole: bool, d: &Arc<Digest>, cmd: &Cmd, ran: bool) {
    let (fit, named) = (s.repeatable(), s.named());
    let q = s.q();
    // PostgreSQL: the transaction has failed, and nothing runs until it ends.
    let failed = q.names.is_some() && q.locked;
    // There, whoever calls a function in PL/pgSQL once would be left out from then on. The results do not matter here.
    let opaque = q.names.is_none() && q.opaque;
    let Some(m) = q.app.mirror.load_full() else { return };
    let skip = match d.shape.block.and_then(Skip::of) {
        Some(why) => Some(why),
        None if !whole => Some(Skip::TooLong),
        None if !fit || opaque || failed => Some(Skip::SessionState),
        None if q.uses_temp(d) => Some(Skip::TemporaryTable),
        None if crate::limit::at(Stage::Only) => Some(Skip::MemoryShort),
        None => None,
    };
    if let Some(why) = skip {
        return m.skip(why);
    }
    let ctx = s.about();
    if !ctx.replayable {
        return m.skip(Skip::SessionState);
    }
    let o = Offer { ctx, digest: d.clone(), cmd: cmd.clone(), named };
    if m.only_misses() && !ran { s.q().offer = Some(o) } else { s.q().give(o) }
}

/// If a rule forbids this query, the client gets an error.
pub async fn blocked<P: Protocol>(s: &mut P, f: &Bytes, d: &Digest) -> Result<bool> {
    let q = s.q();
    let Some(r) = q.policy.query(d).filter(|r| r.blocked) else { return Ok(false) };
    let why = r.message.as_ref().map(|m| format!(": {m}")).unwrap_or_default();
    q.count(d, Err(No::Blocked));
    q.source = None;
    inc(&d.c.refused);
    s.refuse(f, Refusal::Blocked, &format!("query '{}' is blocked{why} (FunCache)", d.id_text)).await?;
    Ok(true)
}

/// Before a query runs on the database: wait until the limits of the user and the group allow it.
/// false = they did not in time, and the client has got an error.
pub async fn enter_database<P: Protocol>(s: &mut P, f: &Bytes, d: Option<&Digest>, since: Instant) -> Result<bool> {
    // Others may be waiting for this session.
    if !s.q().locked && !s.q().open {
        crate::limit::turn().await;
    }
    let app = s.q().app.clone();
    let tenant = s.q().seat.0.clone();
    // Not between a statement and the question what it did, which only MySQL knows.
    if s.q().names.is_some() || d.is_none_or(|d| d.shape.block != Some(Block::SessionFunction)) {
        s.limit_time(app.db_timeout(&tenant, d)).await?;
    }
    let pattern = d.and_then(|d| app.slots_of(d).map(|s| (s, d)));
    if !tenant.db.on() && !app.db.on() && pattern.is_none() {
        return Ok(true);
    }
    // Others may be waiting for this session.
    let free = s.q().locked || s.q().open;
    let longest = d.and_then(|d| s.q().policy.query(d)?.database_wait);
    let c = d.map(|d| &d.c);
    let guess = c.and_then(|c| c.backend_us.load(Relaxed).checked_div(c.backend_calls.load(Relaxed))).unwrap_or(0);
    let mut wait = std::pin::pin!(async {
        let (mut held, mut all) = (vec![], Waited::default());
        // First, so that those who wait here take nothing from other queries of the user.
        let slot = match &pattern {
            Some((p, _)) => {
                let (slot, t) = p.turn_of_pattern(since, longest, free).await.map_err(|e| (e, "query"))?;
                all.time = t;
                Some(slot)
            }
            None => None,
        };
        for (l, who) in [(&tenant.db, "user"), (&app.db, "server group")] {
            if l.on() {
                let (h, w) = l.enter(since, guess, free).await.map_err(|e| (e, who))?;
                held.push(h);
                all = Waited { time: all.time + w.time, would: all.would || w.would };
            }
        }
        Ok::<_, (Late, &str)>((held, slot, all))
    });
    // Do not run it for a client that has gone meanwhile.
    let mut watch = true;
    let r = loop {
        tokio::select! {
            biased;
            r = &mut wait => break r,
            n = s.client_input(), if watch => {
                anyhow::ensure!(n? > 0, "client connection lost");
                watch = false;
            }
        }
    };
    let (t, u) = (app.reg.t(), tenant.u());
    let us = match &r {
        Ok((.., w)) => w.time.as_micros() as u64,
        Err(_) => since.elapsed().as_micros() as u64,
    };
    if us > 0 {
        [&t.db_waited, &u.db_waited].into_iter().for_each(inc);
        [&t.db_waited_us, &u.db_waited_us].into_iter().for_each(|c| add(c, us));
        if let Some(c) = c {
            inc(&c.waited);
            add(&c.waited_us, us);
        }
    }
    match r {
        Ok((held, slot, w)) => {
            [&t.db_would_wait, &u.db_would_wait].into_iter().for_each(|c| add(c, w.would as u64));
            (s.q().held, s.q().slot) = (held, slot);
            Ok(true)
        }
        Err((Late(why), who)) => {
            [&t.db_refused, &u.db_refused].into_iter().chain(c.map(|c| &c.refused)).for_each(inc);
            s.q().source = None;
            let name = match (who, &pattern) {
                ("user", _) => &tenant.name,
                ("query", Some((_, d))) => &d.id_text,
                _ => &app.cfg.cluster,
            };
            let m = format!("{who} '{name}': {why} (FunCache)");
            s.refuse(f, Refusal::Limit, &m).await?;
            Ok(false)
        }
    }
}

/// Run on the server without storing the result.
async fn direct<P: Protocol>(s: &mut P, f: &Bytes, key: Key, d: &Digest, since: Instant) -> Result<()> {
    direct_in_turn(s, f, key, d, since, None).await
}
/// `turn`: the permission to run it, given back when the answer begins. How fast the client reads must not hold up others.
async fn direct_in_turn<P: Protocol>(
    s: &mut P,
    f: &Bytes,
    key: Key,
    d: &Digest,
    since: Instant,
    turn: Option<tokio::sync::OwnedSemaphorePermit>,
) -> Result<()> {
    let turn = Mutex::new(turn);
    let answers = || drop(turn.lock().take());
    if !enter_database(s, f, Some(d), since).await? {
        return Ok(());
    }
    s.q().runs();
    let hash = d.shape.block.is_none() && s.q().app.reg.sampled(d, key);
    let x = s.run(f, Want { hash, answers: Some(&answers), ..Default::default() }).await?;
    let fault = s.fault(&x);
    s.q().ran(d, &x, fault);
    if hash && x.error.is_none() {
        s.q().app.reg.sample(d, key, Some(x.hash));
    }
    Ok(())
}

async fn reply<P: Protocol>(s: &mut P, e: &Arc<Entry>, source: Source) -> Result<()> {
    e.hit();
    let d = &e.spec.digest;
    let q = s.q();
    q.served(d, source, e.len(), e.s.runtime_us);
    if q.app.reg.sampled(d, e.key) {
        q.app.reg.sample(d, e.key, None);
    }
    s.send_shared(e).await
}

async fn cached<P: Protocol>(s: &mut P, r: Request<'_>) -> Result<()> {
    let app = s.q().app.clone();
    let local = app.local();
    let Ok(grant) = r.plan.grant else { return direct(s, r.frame, r.key, r.digest, r.since).await };
    s.q().register();
    let floor = if r.directive.is_some_and(|d| d.refresh) { now_ms() } else { s.q().floor(r.digest, &r.plan.reads) };
    let deadline = Instant::now() + app.cfg.cache.coalesce_timeout.get();
    let alone = s.q().alone();
    // Inside a transaction the result may come from an old snapshot, which must not be given to others.
    let may_fill = !s.q().open;
    // The rules may allow a shorter age now than when the result was stored.
    let young = |x: &Times| x.expires.min(x.created + grant.ttl_ms) > now_ms() && x.created > floor;
    // Found, but the data has changed since.
    let (changes, tables, mins) = (&app.changes, &r.plan.reads.tables, &r.plan.mins);
    let me = s.q().user.clone();
    let old = Mutex::new(None);
    let current = |x: Result<(), Old>| match x {
        Ok(()) => true,
        Err(why) => {
            *old.lock() = Some(why);
            false
        }
    };
    let fresh = |e: &Entry| young(&e.s) && current(changes.check_entry(e, &me, tables, mins));
    if r.digest.ttl_ms.load(Relaxed) != grant.ttl_ms {
        r.digest.ttl_ms.store(grant.ttl_ms, Relaxed);
    }
    let mut gate = None;
    for _ in 0..8 {
        let found = local.get(&r.key);
        if let Some(e) = found.as_ref().filter(|e| fresh(e)) {
            return reply(s, &crate::pack::used(&app, e.clone()), Source::Local).await;
        }
        if s.q().note.is_some_and(|n| n.why.is_empty()) {
            s.q().remark(match (&found, &*old.lock()) {
                (None, _) => "absent",
                (Some(e), _) if e.s.created <= floor => "own write or flush",
                (_, Some(Old::Changed(..))) => "changed",
                (_, Some(Old::Unconfirmed)) => "unconfirmed",
                (_, Some(Old::Revoked)) => "privileges",
                (Some(_), None) => "expired",
            });
        }
        // What a replica returns now may be too old to be kept.
        let asked = now_ms();
        let Some(behind) = s.q().behind_ms().filter(|b| *b < grant.ttl_ms) else {
            s.q().remark("replica lag");
            break;
        };
        if !may_fill || local.skipped(r.key, now_ms()) {
            s.q().remark(if may_fill { "result not storable" } else { "transaction" });
            break;
        }
        let flight = match local.flights.join(r.key, app.cfg.cache.max_same_query) {
            Join::Leader(f) => f,
            Join::Follower(w) => {
                gate = Some(w.gate);
                if r.digest.rarely_cacheable() {
                    break; // waiting would most likely be for nothing
                }
                match tokio::time::timeout_at(deadline.into(), wait(w.rx)).await {
                    Ok(Outcome::Done(e))
                        if e.s.created > floor && changes.check_entry(&e, &me, tables, mins).is_ok() =>
                    {
                        return reply(s, &e, Source::Waited).await;
                    }
                    Ok(Outcome::Error(b)) => {
                        s.q().served(r.digest, Source::Waited, b.len(), 0);
                        s.send(&b).await?;
                        return Ok(());
                    }
                    // Started before this session's own write, or not finished: try again.
                    Ok(Outcome::Done(_) | Outcome::Abandoned | Outcome::Pending) => continue,
                    Ok(Outcome::NotShareable) | Err(_) => break,
                }
            }
        };
        // Someone may have finished between the lookup and joining.
        if let Some(e) = local.get(&r.key).filter(|e| fresh(e)) {
            flight.finish(Outcome::Done(e.clone()));
            return reply(s, &e, Source::Local).await;
        }
        let spec = app.specs.get(Spec {
            ctx: s.about(),
            digest: r.digest.clone(),
            reads: r.plan.reads.clone(),
            hints: Hints { comment: r.directive, session: s.q().hint },
            mins: r.plan.mins.clone(),
        });
        let early = local.evictions.early(r.key);
        if early {
            s.q().remark("evicted");
        }
        let (sql, exec) = match &r.cmd {
            Cmd::Query(sql) => (sql, None),
            Cmd::Stmt { sql, exec } => (sql, Some(&exec[..])),
        };
        let about = spec.ctx.clone();
        let pin = r.digest.shape.pinned.then_some(Pin { sql, exec, set: &about.set_log });
        // Another proxy may have other settings.
        let wanted = |x: &Stored| app.cfg.cache.with_warnings || !x.warned(about.caps);
        let good = |x: &Stored| young(x) && wanted(x) && current(changes.check(x, &me, tables, mins, pin));
        let lease = match app.acquire(r.key, r.digest, good, grant.ttl_ms, Some(deadline)).await {
            Acquired::Hit(x) => {
                let e = Entry::new(r.key, &x, spec, &r.cmd);
                insert(&app, e.clone(), grant.prefetch);
                flight.finish(Outcome::Done(e.clone()));
                add(&app.reg.t().early_shared, early as u64);
                return reply(s, &e, Source::Shared).await;
            }
            Acquired::Run(l) => l,
            Acquired::Busy => None,
        };
        inc(&r.digest.c.miss);
        inc(&app.reg.t().miss);
        add(&app.reg.t().early_miss, early as u64);
        let why = old.lock().take();
        s.q().count_old(r.digest, tables, why);
        // Those who want the same result meanwhile wait for this one.
        if !enter_database(s, r.frame, Some(r.digest), r.since).await? {
            return Ok(());
        }
        s.q().runs();
        if r.digest.unexplained.load(Relaxed) {
            s.only_changes().await?;
        }
        let started = now_ms();
        // Waiting took time, in which the replica can have fallen further behind.
        let behind = s.q().behind_ms().unwrap_or(behind + started.saturating_sub(asked));
        let created = started.saturating_sub(behind);
        let from = (created, changes.position(created, behind));
        // After the number was read: what is lost from now on ends this result.
        let same_rights = s.q().names.is_some() || s.q().mongodb || changes.lost() == s.q().lost;
        // Shared between the callback for oversized results and the normal end.
        let mut hold = Some((flight, lease));
        let mut too_large = || {
            local.skip.insert(r.key, now_ms() + grant.ttl_ms.max(10_000));
            inc(&app.reg.t().too_large);
            r.digest.not_cacheable.fetch_add(1, Relaxed);
            if let Some((f, _)) = hold.take() {
                f.finish(Outcome::NotShareable);
            }
        };
        let hash = app.reg.sampled(r.digest, r.key);
        let want = Want {
            keep: app.cfg.cache.max_result.0 as usize,
            hash,
            too_large: Some(&mut too_large),
            finished: None,
            answers: None,
        };
        let x = s.run(r.frame, want).await?;
        let fault = s.fault(&x);
        s.q().ran(r.digest, &x, fault);
        if hash && x.error.is_none() {
            app.reg.sample(r.digest, r.key, Some(x.hash));
        }
        if x.unfinished {
            if same_rights {
                let (ttl_ms, prefetch) = (grant.ttl_ms, grant.prefetch);
                let (key, cmd, load) = (r.key, r.cmd.clone(), x.load);
                s.later(Later { key, spec, cmd, from, ttl_ms, started, load, prefetch });
            }
            if let Some((flight, _)) = hold {
                flight.finish(Outcome::NotShareable);
            }
        } else if let Some((flight, lease)) = hold {
            match (storable(&x, from, grant.ttl_ms, started), fault, x.wire) {
                _ if !same_rights => flight.finish(Outcome::Abandoned),
                (Some(s), ..) => {
                    app.keep_told(r.key, &s, x.told);
                    let x = s;
                    r.digest.not_cacheable.store(0, Relaxed);
                    let e = Entry::new(r.key, &x, spec, &r.cmd);
                    insert(&app, e.clone(), grant.prefetch);
                    flight.finish(Outcome::Done(e.clone()));
                    if let Some(l) = lease {
                        l.store(x, e.spec.clone());
                    }
                }
                // Too long for this user, and nobody else can wait for it: the others would run into the same limit.
                (None, Some(Fault::TimeLimit), Some(w)) if alone => {
                    flight.finish(Outcome::Error(w));
                }
                // Interrupted by KILL or a time limit: says nothing about the query itself.
                (None, Some(Fault::TimeLimit | Fault::Interrupted), _) => flight.finish(Outcome::Abandoned),
                (None, Some(_), Some(w)) => flight.finish(Outcome::Error(w)),
                // Asks better next time.
                _ if x.unexplained && !r.digest.unexplained.swap(true, Relaxed) => flight.finish(Outcome::NotShareable),
                _ => {
                    local.skip.insert(r.key, now_ms() + grant.ttl_ms);
                    r.digest.not_cacheable.fetch_add(1, Relaxed);
                    flight.finish(Outcome::NotShareable);
                }
            }
        }
        if x.client_lost {
            bail!("client connection lost");
        }
        return Ok(());
    }
    inc(&r.digest.c.miss);
    inc(&app.reg.t().miss);
    // Clients that waited together must not all start at the same moment. The time limit is for the case that
    // those before us are held up by slow readers.
    let turn = match gate {
        Some(g) => tokio::time::timeout(Duration::from_secs(5), g.acquire_owned()).await.ok().and_then(|x| x.ok()),
        None => None,
    };
    direct_in_turn(s, r.frame, r.key, r.digest, r.since, turn).await
}

pub fn first16(h: blake3::Hasher) -> u128 {
    u128::from_be_bytes(h.finalize().as_bytes()[..16].try_into().unwrap())
}
