//! Finding out what changes in PostgreSQL: a temporary replication slot in each database, read with `test_decoding`.
//!
//! The stream has the rows of all tables, but nothing about definitions. Transactions that change those show up as
//! empty ones, and then the catalog is compared with what it was. Slots end with their connection, so nothing makes the
//! server keep its WAL for a proxy that is gone; after a lost connection, everything counts as changed.

use super::auth::{login, login_any};
use super::exchange::{Row, rows};
use super::wire::{build, field};
use crate::app::App;
use crate::binlog::Changed;
use crate::invalidate::{ALL, Abort, Announcer, Catalog, LATE, Roles, VISIBLE};
use crate::mysql::wire::Conn;
use crate::topology::Server;
use anyhow::{Context, Result, bail, ensure};
use bytes::{Buf, Bytes};
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::convert::Infallible;
use std::io;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// Look for new databases this often.
const DATABASES: Duration = Duration::from_secs(10);
/// The most that is kept of a message. Rows can be long, but only the name of the table matters.
const HEAD: usize = 64 << 10;
/// Comparing the catalog may take this part of the time.
const SHARE: u32 = 20;
/// As many slots and senders are left to others, unless the databases are listed in the configuration.
const SPARE: i64 = 2;

/// One database.
#[derive(Default)]
struct Feed {
    state: Mutex<State>,
    /// Ask the server how far it is.
    ask: Notify,
    /// A transaction without rows: it probably changed a definition.
    hint: Notify,
    /// Transactions since the catalog was looked at.
    unseen: Mutex<Vec<u32>>,
}

#[derive(Default)]
struct State {
    up: bool,
    /// Nothing is known about the time before.
    fresh: bool,
    why: String,
    /// Tables as named in the stream.
    tables: BTreeSet<String>,
    /// The same after looking at the catalog, for definitions that changed.
    names: BTreeSet<String>,
    all: bool,
    /// How often definitions changed.
    ddl: u64,
    xids: Vec<u32>,
    transactions: u64,
    bytes: u64,
    /// Everything before this was read.
    pos: u64,
    catalog: Arc<Known>,
}

/// What the main loop remembers about a database.
struct Followed {
    feed: Arc<Feed>,
    _task: Abort<()>,
    /// (When, end of the WAL then) of what is not reached yet.
    targets: VecDeque<(Instant, u64)>,
    /// All changes until then have been announced.
    good: Option<Instant>,
    transactions: u64,
    bytes: u64,
    pos: u64,
    why: String,
    up: bool,
}

/// The definitions in a database.
#[derive(Default)]
struct Known {
    catalog: Catalog,
    /// What tables look like, as a number.
    looks: HashMap<String, String>,
    others: String,
    /// (Role, member) and a number for the kind of membership. Without a role: special powers.
    members: HashMap<(String, String), String>,
    roles: Roles,
    /// Changes of these are not in the WAL.
    untracked: BTreeSet<String>,
}

pub fn lsn(s: &str) -> Option<u64> {
    let (a, b) = s.split_once('/')?;
    Some(u64::from_str_radix(a, 16).ok()? << 32 | u64::from_str_radix(b, 16).ok()?)
}
pub fn lsn_text(n: u64) -> String {
    format!("{:X}/{:X}", n >> 32, n as u32)
}

fn get<'a>(r: &'a Row, name: &str) -> &'a str {
    r.get(name).and_then(|v| v.as_deref()).unwrap_or("")
}
async fn ask(c: &mut Conn, q: &str) -> Result<Vec<Row>> {
    tokio::time::timeout(Duration::from_secs(30), rows(c, q)).await.context("no answer")?
}

/// Follow all databases of the primary until something goes wrong.
pub async fn read(me: &mut Announcer) -> Result<Infallible> {
    let app = me.app.clone();
    me.place = None;
    let mut servers = app.backend.servers.view.subscribe();
    let server = app.backend.servers.primary(Duration::from_secs(5)).await?;
    let (user, pw) = app.cfg.invalidation_account(&server.address);
    me.beat.server = server.address.clone();
    let chosen = &app.cfg.invalidation.databases;
    let mut side = login_any(&app.backend, &server, &user, &pw, chosen).await?;
    let side = &mut side.c;
    let r =
        ask(side, "select pg_catalog.current_setting('wal_level') l, pg_catalog.pg_is_in_recovery()::int r").await?;
    let r = r.first().context("no answer")?;
    ensure!(get(r, "r") == "0", "{} is a replica", server.address);
    let level = get(r, "l");
    ensure!(level == "logical", "{} has wal_level = {level}: set it to logical and restart it", server.address);

    let wake = Arc::new(Notify::new());
    let mut all: BTreeMap<String, Followed> = BTreeMap::new();
    let (mut look, mut cycle, mut last) = (Instant::now(), Instant::now(), Instant::now());
    let mut untracked = Instant::now();
    // In a cycle, we wait until everything has been read that was there at its start.
    let mut since: Option<Instant> = None;
    // Announced again: a change can be in the WAL before others see it.
    let mut again: Vec<Instant> = vec![];
    let fallback = Duration::from_millis(app.cfg.invalidation.fallback_ttl.0.max(1_000));
    loop {
        let next = if since.is_some() { last + Duration::from_millis(100) } else { cycle };
        let next = again.iter().fold(next, |a, b| a.min(*b));
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep_until(next.into()) => {}
            _ = servers.changed() => {
                let p = servers.borrow_and_update().primary.clone();
                ensure!(p.is_none_or(|p| Arc::ptr_eq(&p, &server)), "another server is the primary now");
                continue;
            }
        }
        // Many small transactions together.
        tokio::time::sleep_until((last + Duration::from_millis(10)).into()).await;
        last = Instant::now();
        if look <= last {
            look = last + DATABASES;
            let found = databases(side, chosen, &all).await?;
            all.retain(|db, _| found.contains(db));
            for db in found {
                all.entry(db.clone()).or_insert_with(|| follow(&app, &server, &user, &pw, db, &wake));
            }
        }
        if since.is_none() && cycle <= last {
            let q = "select pg_catalog.pg_current_wal_flush_lsn()::text n, \
                     pg_catalog.current_setting('synchronous_standby_names') s";
            let r = ask(side, q).await?;
            let r = r.first().context("no answer")?;
            // It would count FunCache as a replica that has confirmed a commit.
            ensure!(
                !get(r, "s").contains('*'),
                "{} has synchronous_standby_names = '{}': FunCache would count as one of them. Name them instead of '*'",
                server.address,
                get(r, "s")
            );
            let end = lsn(get(r, "n")).context("no position")?;
            all.values_mut().for_each(|f| f.targets.push_back((last, end)));
            since = Some(last);
        }
        if since.is_some() {
            all.values().filter(|f| !f.targets.is_empty()).for_each(|f| f.feed.ask.notify_one());
        }

        let (mut names, mut xids, mut everything) = (BTreeSet::new(), vec![], false);
        for f in all.values_mut() {
            let mut s = f.feed.state.lock();
            if std::mem::take(&mut s.fresh) {
                everything = true;
                again.push(last + Duration::from_secs(1));
            }
            everything |= std::mem::take(&mut s.all);
            me.beat.definitions += std::mem::take(&mut s.ddl);
            names.append(&mut s.names);
            xids.append(&mut s.xids);
            let c = Changed { tables: s.tables.iter().map(|t| (t.clone(), false)).collect(), ..Default::default() };
            if !s.tables.is_empty() {
                s.tables.clear();
                names.extend(s.catalog.catalog.expand(&c));
            }
            (f.transactions, f.bytes, f.pos, f.up) = (s.transactions, s.bytes, s.pos, s.up);
            f.why.clone_from(&s.why);
        }
        // Also if nobody else changes anything, someone may have started to look at old data just now.
        everything |= again.iter().any(|t| *t <= last);
        again.retain(|t| *t > last);
        wait_visible(side, &xids).await?;
        me.beat.transactions = all.values().map(|f| f.transactions).sum();
        me.beat.bytes = all.values().map(|f| f.bytes).sum();
        if everything {
            names = [ALL.to_string()].into();
        }
        if !names.is_empty() {
            me.announce(names.into_iter().collect()).await?;
        }
        if untracked <= last {
            untracked = last + fallback;
            let list = |f: &Followed| f.feed.state.lock().catalog.untracked.iter().cloned().collect::<Vec<_>>();
            let list: Vec<_> = all.values().flat_map(list).collect();
            for some in list.chunks(crate::invalidate::MAX_LIST) {
                me.announce(some.to_vec()).await?;
            }
        }
        for f in all.values_mut() {
            if !f.up {
                (f.good, f.targets) = (None, Default::default());
            }
            while let Some(t) = f.targets.front().filter(|t| t.1 <= f.pos) {
                f.good = Some(t.0);
                f.targets.pop_front();
            }
        }
        let Some(start) = since else { continue };
        if all.values().all(|f| !f.up || f.good >= since) || start.elapsed() > Duration::from_millis(500) {
            (since, cycle) = (None, start + Duration::from_secs(1));
            report(me, &all);
            me.announce(vec![]).await?;
        }
    }
}

/// What works, for the others.
fn report(me: &mut Announcer, all: &BTreeMap<String, Followed>) {
    let b = &mut me.beat;
    b.position = all.values().map(|f| f.pos).filter(|p| *p > 0).min().map(lsn_text).unwrap_or_default();
    b.databases = Some(vec![]);
    b.missing.clear();
    b.unknown_views = 0;
    for (db, f) in all {
        match f.good {
            Some(t) if t.elapsed() < LATE => {
                b.databases.as_mut().unwrap().push(db.to_lowercase());
                b.unknown_views += f.feed.state.lock().catalog.catalog.blind.len() as u64;
            }
            Some(t) => drop(b.missing.insert(db.clone(), format!("reading is {} s behind", t.elapsed().as_secs()))),
            None => drop(b.missing.insert(db.clone(), f.why.clone())),
        }
    }
    if b.databases.as_ref().is_some_and(|d| !d.is_empty()) {
        b.n += 1;
        b.problem = None;
    } else {
        let why = b.missing.iter().next().map(|(db, why)| format!("database {db}: {why}"));
        b.problem = Some(why.unwrap_or("no database that the account may connect to".into()));
    }
}

/// The databases to follow. Without a list, the busiest ones, and some slots are left to others.
async fn databases(c: &mut Conn, chosen: &[String], now: &BTreeMap<String, Followed>) -> Result<Vec<String>> {
    if !chosen.is_empty() {
        return Ok(chosen.to_vec());
    }
    let q = "select pg_catalog.current_setting('max_replication_slots')::int \
             - (select count(*) from pg_catalog.pg_replication_slots) a, \
             pg_catalog.current_setting('max_wal_senders')::int \
             - (select count(*) from pg_catalog.pg_stat_replication) b";
    let r = ask(c, q).await?;
    let n = |k| r.first().and_then(|r| get(r, k).parse::<i64>().ok()).context("no answer");
    let free = n("a")?.min(n("b")?);
    let q = "select d.datname n from pg_catalog.pg_database d left join pg_catalog.pg_stat_database s on s.datid = d.oid \
             where d.datallowconn and not d.datistemplate and pg_catalog.has_database_privilege(d.oid, 'connect') \
             order by s.xact_commit desc nulls last, 1";
    let mut v: Vec<_> = ask(c, q).await?.iter().map(|r| get(r, "n").to_string()).collect();
    // Those that are followed already stay.
    let up = |db: &String| now.get(db).is_some_and(|f| f.feed.state.lock().up);
    v.sort_by_key(|db| !up(db));
    let ours = v.iter().filter(|db| up(db)).count() as i64;
    v.truncate((ours + free - SPARE).max(1) as usize);
    Ok(v)
}

fn follow(app: &Arc<App>, server: &Arc<Server>, user: &str, pw: &str, db: String, wake: &Arc<Notify>) -> Followed {
    let feed = Arc::new(Feed::default());
    feed.state.lock().why = "connecting".into();
    let (app, server, f, wake) = (app.clone(), server.clone(), feed.clone(), wake.clone());
    let (user, pw) = (user.to_string(), pw.to_string());
    let task = Abort(tokio::spawn(async move {
        let mut pause = 1;
        loop {
            let Err(e) = one(&app, &server, &user, &pw, &db, &f, &wake).await;
            let was = {
                let mut s = f.state.lock();
                s.why = format!("{e:#}");
                std::mem::take(&mut s.up)
            };
            wake.notify_one();
            pause = if was { 1 } else { (pause * 2).min(30) };
            tracing::warn!("{}: following changes of database {db:?}: {e:#}", app.cfg.cluster);
            tokio::time::sleep(Duration::from_secs(pause)).await;
        }
    }));
    Followed {
        feed,
        _task: task,
        targets: Default::default(),
        good: None,
        transactions: 0,
        bytes: 0,
        pos: 0,
        why: String::new(),
        up: false,
    }
}

/// Follow one database until something goes wrong.
async fn one(
    app: &Arc<App>,
    server: &Arc<Server>,
    user: &str,
    pw: &str,
    db: &str,
    feed: &Feed,
    wake: &Notify,
) -> Result<Infallible> {
    let limit = Duration::from_secs(20);
    let l = login(&app.backend, server, user, pw, db, &[("replication", "database")]);
    let mut stream = tokio::time::timeout(limit, l).await.context("no answer to the login")??;
    let l = login(&app.backend, server, user, pw, db, &[("search_path", "pg_catalog")]);
    let mut side = tokio::time::timeout(limit, l).await.context("no answer to the login")??;
    let mut b = [0u8; 8];
    aws_lc_rs::rand::fill(&mut b).ok().context("random numbers")?;
    let slot = format!("funcache_{:016x}", u64::from_be_bytes(b));
    feed.state.lock().why = "waiting for the end of transactions that have written something already".into();
    // Without a time limit: the server waits for older transactions.
    rows(&mut stream.c, &format!("CREATE_REPLICATION_SLOT {slot} TEMPORARY LOGICAL test_decoding NOEXPORT_SNAPSHOT"))
        .await?;
    let q = format!("START_REPLICATION SLOT {slot} LOGICAL 0/0 (\"include-xids\" 'on', \"skip-empty-xacts\" 'off')\0");
    stream.c.send(&build(b'Q', q.as_bytes())).await?;
    let mut s = Stream { c: stream.c, skip: 0, read: Instant::now() };
    match s.next().await?.context("the server closed the connection")? {
        (b'W', _) => {}
        (b'E', m) => bail!("{}", field(&m, b'M')),
        _ => bail!("unexpected answer"),
    }
    // From here on, nothing is missed.
    let first = load(&mut side.c, db).await?;
    {
        let mut s = feed.state.lock();
        *s = State {
            up: true,
            fresh: true,
            transactions: s.transactions,
            bytes: s.bytes,
            ddl: 1,
            catalog: Arc::new(first),
            ..Default::default()
        };
    }
    tracing::info!("{}: following changes of database {db:?} from now on", app.cfg.cluster);
    wake.notify_one();
    tokio::select! {
        r = definitions(&mut side.c, db, feed, wake, app.cfg.invalidation.fallback_ttl.get()) => r,
        r = stream_of(&mut s, db, feed, wake) => r,
    }
}

/// Reads messages, and only the beginning of long ones.
struct Stream {
    c: Conn,
    skip: usize,
    read: Instant,
}
impl Stream {
    /// Type and content. None = closed. Cancel-safe.
    async fn next(&mut self) -> io::Result<Option<(u8, Bytes)>> {
        loop {
            let n = self.skip.min(self.c.rbuf.len());
            self.c.rbuf.advance(n);
            self.skip -= n;
            if self.skip == 0
                && let Some(h) = self.c.rbuf.get(..5)
            {
                let n = u32::from_be_bytes(h[1..].try_into().unwrap()) as usize + 1;
                if n < 5 {
                    return Err(io::Error::other("bad message"));
                }
                let part = n.min(HEAD);
                if self.c.rbuf.len() >= part {
                    let mut m = self.c.rbuf.split_to(part).freeze();
                    self.skip = n - part;
                    let kind = m[0];
                    m.advance(5);
                    return Ok(Some((kind, m)));
                }
            }
            // The server sends each row by itself. When many arrive, let some gather.
            if self.read.elapsed() < Duration::from_micros(500) {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
            let n = self.c.fill().await?;
            self.read = Instant::now();
            if n == 0 {
                return Ok(None);
            }
        }
    }
}

async fn stream_of(s: &mut Stream, db: &str, feed: &Feed, wake: &Notify) -> Result<Infallible> {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    let mut tx = Tx::default();
    let (mut pos, mut heard) = (0u64, Instant::now());
    let status = |pos: u64, reply: bool| {
        let mut b = vec![b'r'];
        (0..3).for_each(|_| b.extend_from_slice(&pos.to_be_bytes()));
        b.extend_from_slice(&0u64.to_be_bytes());
        b.push(reply as u8);
        build(b'd', &b)
    };
    loop {
        let (kind, m) = tokio::select! {
            m = s.next() => m?.context("the server closed the connection")?,
            _ = feed.ask.notified() => {
                s.c.send(&status(pos, true)).await?;
                continue;
            }
            _ = tick.tick() => {
                ensure!(heard.elapsed() < Duration::from_secs(60), "no answer");
                s.c.send(&status(pos, false)).await?;
                continue;
            }
        };
        heard = Instant::now();
        match (kind, m.first()) {
            (b'd', Some(b'k')) if m.len() >= 18 => {
                pos = pos.max(u64::from_be_bytes(m[1..9].try_into().unwrap()));
                feed.state.lock().pos = pos;
                wake.notify_one();
                if m[17] != 0 {
                    s.c.send(&status(pos, false)).await?;
                }
            }
            (b'd', Some(b'w')) if m.len() >= 25 => {
                tx.bytes += (m.len() + s.skip) as u64;
                if let Some(xid) = tx.read(&m[25..], s.skip > 0) {
                    let mut st = feed.state.lock();
                    st.transactions += 1;
                    st.bytes += std::mem::take(&mut tx.bytes);
                    st.xids.push(xid);
                    st.all |= std::mem::take(&mut tx.all);
                    for t in &tx.tables {
                        names(db, t, &mut st.tables);
                    }
                    drop(st);
                    feed.unseen.lock().push(xid);
                    if tx.tables.is_empty() {
                        feed.hint.notify_one();
                    } else {
                        wake.notify_one();
                    }
                    tx.tables.clear();
                    tx.last.clear();
                }
            }
            (b'E', _) => bail!("{}", field(&m, b'M')),
            (b'N' | b'S' | b'd', _) => {}
            _ => bail!("the server ended the stream"),
        }
    }
}

type Table = (String, String);

/// The transaction that is being read.
#[derive(Default)]
struct Tx {
    tables: BTreeSet<Table>,
    all: bool,
    bytes: u64,
    /// The name of the last table, as text: often the next row is of the same.
    last: Vec<u8>,
}
impl Tx {
    /// One line of test_decoding. Returns the id of a transaction that is complete.
    fn read(&mut self, b: &[u8], cut: bool) -> Option<u32> {
        if let Some(r) = b.strip_prefix(b"table ") {
            if !self.last.is_empty() && r.starts_with(&self.last) {
                return None;
            }
            match list(r) {
                Some((v, n)) => {
                    self.tables.extend(v);
                    self.last = r[..n].to_vec();
                }
                None => {
                    if !cut {
                        tracing::warn!("not understood: {:.200}", String::from_utf8_lossy(b));
                    }
                    self.all = true;
                }
            }
        } else if b.starts_with(b"BEGIN") {
            self.tables.clear();
            self.last.clear();
        } else if let Some(r) = b.strip_prefix(b"COMMIT ") {
            let r = r.split(|b| *b == b' ').next()?;
            return Some(std::str::from_utf8(r).ok()?.parse::<u64>().ok()? as u32);
        }
        None
    }
}

/// `a.b, "C"."d""e": ` Returns the tables, and the length up to and with the colon.
fn list(b: &[u8]) -> Option<(Vec<Table>, usize)> {
    let mut at = 0;
    let mut word = |ends: &[u8]| {
        let mut w = vec![];
        if b.get(at) == Some(&b'"') {
            at += 1;
            loop {
                match (b.get(at)?, b.get(at + 1)) {
                    (b'"', Some(b'"')) => at += 1,
                    (b'"', _) => break,
                    _ => {}
                }
                w.push(b[at]);
                at += 1;
            }
            at += 1;
        } else {
            while !ends.contains(b.get(at)?) {
                w.push(b[at]);
                at += 1;
            }
        }
        let end = *b.get(at).filter(|c| ends.contains(c))?;
        at += 1;
        Some((String::from_utf8_lossy(&w).into_owned(), end, at))
    };
    let mut out = vec![];
    loop {
        let schema = word(b".")?.0;
        let (table, end, n) = word(b",:")?;
        out.push((schema, table));
        if end == b':' {
            return Some((out, n));
        }
        // The space after the comma.
        word(b" ")?;
    }
}

/// The names under which queries know a table. Those in quotes can have dots, which queries are not told apart by.
fn names(db: &str, (schema, table): &Table, out: &mut BTreeSet<String>) {
    let full = format!("{db}.{schema}.{table}").to_lowercase();
    if schema.contains('.') || table.contains('.') {
        out.insert(format!("{schema}.{table}").to_lowercase());
        out.insert(format!("{db}.{table}").to_lowercase());
        out.insert(table.to_lowercase());
    }
    out.insert(full);
}

/// Wait until other sessions see what these transactions did.
async fn wait_visible(c: &mut Conn, xids: &[u32]) -> Result<()> {
    let (mut pause, start) = (0, Instant::now());
    while !xids.is_empty() {
        let r = ask(c, "select pg_catalog.txid_current_snapshot()::text s").await?;
        if sees(r.first().map(|r| get(r, "s")).unwrap_or(""), xids).context("bad snapshot")? {
            break;
        }
        ensure!(start.elapsed() < VISIBLE, "a change is in the WAL, but other sessions still don't see it");
        pause = (pause * 2 + 1).min(50);
        tokio::time::sleep(Duration::from_millis(pause)).await;
    }
    Ok(())
}
/// Does a snapshot, `xmin:xmax:running,...`, contain all these transactions? Their numbers wrap around.
fn sees(snapshot: &str, xids: &[u32]) -> Option<bool> {
    let mut p = snapshot.split(':');
    let n = |s: &str| s.parse::<u64>().ok().map(|n| n as u32);
    let (_, max, running) = (n(p.next()?)?, n(p.next()?)?, p.next()?);
    let running: Vec<u32> = running.split(',').filter(|s| !s.is_empty()).map(n).collect::<Option<_>>()?;
    Some(xids.iter().all(|x| (x.wrapping_sub(max) as i32) < 0 && !running.contains(x)))
}

/// Tables and views, and a number for the looks of each: it changes with their definition. ANALYZE and VACUUM do not
/// change it, but VACUUM FULL and CLUSTER do, and REFRESH MATERIALIZED VIEW.
const LOOKS: &str = "select n.nspname s, c.relname t, c.relkind::text k, c.relpersistence::text p, x.h \
    from (select rel, sum(h) h from (\
    select oid rel, hashtextextended(concat_ws(' ', xmin, relfilenode), 1) h from pg_class where relkind in ('r', 'p', 'v', 'm', 'f') \
    union all select attrelid, hashtextextended(concat_ws(' ', attnum, xmin), 2) from pg_attribute where attnum > 0 \
    union all select ev_class, hashtextextended(concat_ws(' ', oid, xmin), 3) from pg_rewrite \
    union all select polrelid, hashtextextended(concat_ws(' ', oid, xmin), 4) from pg_policy \
    union all select inhparent, hashtextextended(concat_ws(' ', inhrelid, xmin), 5) from pg_inherits) y group by rel) x \
    join pg_class c on c.oid = x.rel join pg_namespace n on n.oid = c.relnamespace \
    where c.relkind in ('r', 'p', 'v', 'm', 'f') and c.relpersistence <> 't' \
    and n.nspname not in ('pg_catalog', 'information_schema', 'pg_toast')";
/// Other definitions that can change any result: functions, enums, schemas, settings of roles.
const OTHERS: &str = "select concat_ws(' ', count(*), sum(h)) h from (\
    select hashtextextended(concat_ws(' ', oid, xmin), 1) h from pg_proc where oid >= 16384 \
    union all select hashtextextended(concat_ws(' ', oid, xmin), 2) from pg_enum \
    union all select hashtextextended(concat_ws(' ', oid, xmin), 3) from pg_namespace where nspname !~ '^pg_' \
    union all select hashtextextended(concat_ws(' ', setdatabase, setrole, xmin), 5) from pg_db_role_setting) x";

/// Who is a member of which role, and who has powers of their own. These concern only results of these users.
const MEMBERS: &str = "select r.rolname r, m.rolname m, a.xmin::text h from pg_auth_members a \
    join pg_roles r on r.oid = a.roleid join pg_roles m on m.oid = a.member \
    union all select '', rolname, concat_ws(' ', rolsuper::int, rolbypassrls::int, rolinherit::int) from pg_roles \
    where rolsuper or rolbypassrls or not rolinherit";

/// Who depends on whom: views on what they read, tables on what their policies read, parents on their children.
/// And who runs functions that may read anything.
const EDGES: &str = "with d as (\
    select r.ev_class me, d.refclassid c, d.refobjid o from pg_depend d join pg_rewrite r on r.oid = d.objid \
    join pg_class v on v.oid = r.ev_class where d.classid = 'pg_rewrite'::regclass and v.relkind = 'v' \
    union select p.polrelid, d.refclassid, d.refobjid from pg_depend d join pg_policy p on p.oid = d.objid \
    where d.classid = 'pg_policy'::regclass \
    union select inhparent, 'pg_class'::regclass::oid, inhrelid from pg_inherits) \
    select mn.nspname ms, m.relname mt, bn.nspname bs, b.relname bt from d join pg_class m on m.oid = d.me \
    join pg_namespace mn on mn.oid = m.relnamespace join pg_class b on b.oid = d.o join pg_namespace bn on bn.oid = b.relnamespace \
    where d.c = 'pg_class'::regclass and d.o <> d.me and m.relkind in ('r', 'p', 'v', 'f') and m.oid >= 16384 \
    union all select distinct mn.nspname, m.relname, null, null from d join pg_class m on m.oid = d.me \
    join pg_namespace mn on mn.oid = m.relnamespace join pg_proc p on p.oid = d.o join pg_language l on l.oid = p.prolang \
    where d.c = 'pg_proc'::regclass and m.oid >= 16384 and p.provolatile <> 'i' and l.lanname not in ('internal', 'c')";

async fn load(c: &mut Conn, db: &str) -> Result<Known> {
    // First the numbers: what changes in between is seen the next time.
    let others = ask(c, OTHERS).await.context("reading the catalog")?;
    let others = others.first().map(|r| get(r, "h").to_string()).unwrap_or_default();
    let mut k = Known { others, ..Default::default() };
    for r in ask(c, MEMBERS).await.context("reading the roles")? {
        let (role, member) = (get(&r, "r").to_string(), get(&r, "m").to_string());
        if !role.is_empty() {
            k.roles.members.entry(role.clone()).or_default().push(member.clone());
        }
        *k.members.entry((role, member)).or_default() += &format!("{} ", get(&r, "h"));
    }
    let name = |s: &str, t: &str| format!("{db}.{s}.{t}").to_lowercase();
    let mut hidden = Changed::default();
    for r in ask(c, LOOKS).await.context("reading the catalog")? {
        let me = (get(&r, "s").to_string(), get(&r, "t").to_string());
        if get(&r, "p") == "u" || get(&r, "k") == "f" {
            let mut all = BTreeSet::new();
            names(db, &me, &mut all);
            hidden.tables.extend(all.into_iter().map(|n| (n, false)));
        }
        // Two names can be the same in lower case.
        *k.looks.entry(name(&me.0, &me.1)).or_default() += get(&r, "h");
    }
    for r in ask(c, EDGES).await.context("reading the catalog")? {
        let me = name(get(&r, "ms"), get(&r, "mt"));
        match get(&r, "bt") {
            "" => k.catalog.blind.push(me),
            t => k.catalog.views.entry(name(get(&r, "bs"), t)).or_default().push(me),
        }
    }
    if !hidden.tables.is_empty() {
        let blind = std::mem::take(&mut k.catalog.blind);
        k.untracked = k.catalog.expand(&hidden);
        k.catalog.blind = blind;
    }
    Ok(k)
}

/// Compare the catalog when something may have changed in it.
async fn definitions(c: &mut Conn, db: &str, feed: &Feed, wake: &Notify, idle: Duration) -> Result<Infallible> {
    let members = format!(
        "select concat_ws(' ', count(*), sum(hashtextextended(concat_ws(' ', r, m, h), 6))) from ({MEMBERS}) a"
    );
    let sum = format!("select concat_ws(' ', count(*), sum(h), ({OTHERS}), ({members})) h from ({LOOKS}) z");
    let mut looked = Instant::now();
    let mut before = String::new();
    let mut pause = Duration::ZERO;
    loop {
        // A transaction can change rows and definitions: then there is no hint.
        let regular = pause.max(Duration::from_secs(1));
        tokio::select! {
            _ = feed.hint.notified() => {}
            _ = tokio::time::sleep(regular) => {}
        }
        let xids = std::mem::take(&mut *feed.unseen.lock());
        // Roles are common to all databases, and what is done to them in another one does not show here.
        if xids.is_empty() && !before.is_empty() && looked.elapsed() < idle.max(pause) {
            continue;
        }
        wait_visible(c, &xids).await?;
        let start = Instant::now();
        looked = start;
        let r = ask(c, &sum).await.context("reading the catalog")?;
        let now = r.first().map(|r| get(r, "h").to_string()).unwrap_or_default();
        if now != before {
            let new = Arc::new(load(c, db).await?);
            let old = std::mem::replace(&mut feed.state.lock().catalog, new.clone());
            let differ = |(t, h): (&String, &String), o: &Known| (o.looks.get(t) != Some(h)).then(|| t.clone());
            let mut tables: BTreeSet<String> = new.looks.iter().filter_map(|x| differ(x, &old)).collect();
            tables.extend(old.looks.iter().filter_map(|x| differ(x, &new)));
            // Names with dots have more forms than the catalog tells here.
            let odd = tables.iter().any(|t| t.matches('.').count() != 2 + db.matches('.').count());
            let changed = Changed { tables: tables.into_iter().map(|t| (t, false)).collect(), ..Default::default() };
            let differ =
                |(k, h): (&(String, String), &String), o: &Known| (o.members.get(k) != Some(h)).then(|| k.1.clone());
            let mut users: BTreeSet<String> = new.members.iter().filter_map(|x| differ(x, &old)).collect();
            users.extend(old.members.iter().filter_map(|x| differ(x, &new)));
            if !users.is_empty() {
                let mut s = feed.state.lock();
                s.names.append(&mut old.roles.reach(&users));
                s.names.append(&mut new.roles.reach(&users));
                drop(s);
                wake.notify_one();
            }
            if !changed.is_empty() || old.others != new.others {
                let mut names = old.catalog.expand(&changed);
                names.extend(new.catalog.expand(&changed));
                let mut s = feed.state.lock();
                s.all |= odd || old.others != new.others;
                s.names.append(&mut names);
                s.ddl += 1;
                drop(s);
                wake.notify_one();
            }
            before = now;
        }
        let took = start.elapsed();
        pause = took * SHARE;
        // Not all the time, if applications create temporary tables again and again.
        tokio::time::sleep(took * 9).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn lines() {
        let mut t = Tx::default();
        assert_eq!(t.read(b"BEGIN 7", false), None);
        t.read(b"table public.a: INSERT: id[integer]:1", false);
        t.read(b"table public.a: DELETE: (no-tuple-data)", false);
        t.read(b"table \"S.1\".\"x\"\"y: z\": UPDATE: old-key: id[integer]:1", false);
        t.read(b"table b.c, \"D\".e, f.\"G\": TRUNCATE: (no-flags)", false);
        let all: Vec<_> = t.tables.iter().map(|(a, b)| format!("{a}|{b}")).collect();
        assert_eq!(all, ["D|e", "S.1|x\"y: z", "b|c", "f|G", "public|a"]);
        assert_eq!(t.read(b"COMMIT 7", false), Some(7));
        assert_eq!(t.read(b"COMMIT 8 (at 2026-01-01)", false), Some(8));
        assert!(!t.all);
        t.read(b"table a.b, c.d", true);
        assert!(t.all);
        let mut n = BTreeSet::new();
        names("Shop", &("public".into(), "Odd.Name".into()), &mut n);
        assert!(
            ["odd.name", "shop.odd.name", "public.odd.name", "shop.public.odd.name"].iter().all(|x| n.contains(*x))
        );
    }

    #[test]
    fn snapshots() {
        assert_eq!(sees("10:20:12,15", &[9, 11, 19]), Some(true));
        assert_eq!(sees("10:20:12,15", &[12]), Some(false));
        assert_eq!(sees("10:20:", &[20]), Some(false));
        // 32 bits of 64, around the end.
        assert_eq!(sees("4294967290:4294967300:4294967298", &[u32::MAX, 1]), Some(true));
        assert_eq!(sees("4294967290:4294967300:4294967298", &[2]), Some(false));
        assert_eq!(sees("4294967290:4294967300:", &[4]), Some(false));
        assert_eq!(sees("x", &[4]), None);
        assert_eq!(lsn("16/B374D848").map(lsn_text).as_deref(), Some("16/B374D848"));
    }
}
