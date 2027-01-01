//! Finding out what changes in MongoDB, with change streams.
//!
//! One stream for a replica set. With shards, `mongos` would put the events of all of them in order, and wait for those
//! that have nothing to say, up to 10 seconds. A cache does not need the order, so there is one stream for each shard.
//! After a lost connection, everything counts as changed.

use super::auth::login;
use super::bson::{Build, Elem, elems, get};
use super::exchange::ask;
use super::shape;
use crate::app::App;
use crate::binlog::Changed;
use crate::invalidate::{ALL, Abort, Announcer, Catalog, DOC, LATE, MAX_LIST, USER};
use crate::mysql::wire::Conn;
use crate::topology::Server;
use anyhow::{Context, Result, bail, ensure};
use bytes::Bytes;
use parking_lot::Mutex;
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::convert::Infallible;
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// The server waits this long for changes before it says that there are none. That is how we know.
const WAIT_MS: i32 = 300;
/// Look for new shards this often.
const SHARDS: Duration = Duration::from_secs(2);
/// And for changed privileges, which are not in the stream.
const USERS: Duration = Duration::from_secs(5);
/// Logical times of two servers are never this far apart when they talk to each other.
const APART: u32 = 2;

/// Said if results are in doubt because of that.
const ORDERED: &str = "this mongos does not know streams for single shards, and in the one for all, changes can come 10 s \
    late. Only results with a minimum TTL come from the cache";

/// One stream.
#[derive(Default)]
struct Feed {
    state: Mutex<State>,
}

#[derive(Default)]
struct State {
    up: bool,
    /// Nothing is known about the time before.
    fresh: bool,
    why: String,
    /// Collections, and the documents; None = all of it.
    changed: BTreeMap<String, Option<BTreeSet<u64>>>,
    all: bool,
    /// Collections or views were defined anew.
    ddl: bool,
    /// Does it tell about time series?
    series: bool,
    /// Everything before this moment was read.
    good: Option<Instant>,
    events: u64,
    bytes: u64,
}

struct Followed {
    feed: Arc<Feed>,
    _task: Abort<()>,
}

/// What collections are like.
#[derive(Default)]
struct Known {
    catalog: Catalog,
    /// The `_id` of a changed document does not say which queries have found it.
    loose: BTreeSet<String>,
    series: BTreeSet<String>,
}

pub fn admin(b: Build) -> Vec<u8> {
    b.str("$db", "admin").end()
}

/// What a command with a cursor returns, if it fits into one answer.
async fn list(c: &mut Conn, b: Build, db: &str) -> Result<Vec<Bytes>> {
    let mut r = ask(c, &b.doc("cursor", &Build::default().int("batchSize", 1000).end()).str("$db", db).end()).await?;
    let mut all = vec![];
    loop {
        let cursor = get(&r, "cursor").and_then(|c| c.doc()).context("no cursor")?;
        let part = get(cursor, "firstBatch").or_else(|| get(cursor, "nextBatch")).and_then(|a| a.array());
        all.extend(part.iter().flat_map(|a| elems(a)).map(|e| Bytes::copy_from_slice(e.val)));
        let id = get(cursor, "id").and_then(|i| i.int()).unwrap_or(0);
        if id == 0 {
            return Ok(all);
        }
        let ns = get(cursor, "ns").and_then(|n| n.str()).and_then(|n| n.split_once('.')).map_or("", |n| n.1);
        r = ask(c, &Build::default().long("getMore", id).str("collection", ns).str("$db", db).end()).await?;
    }
}

pub fn text<'a>(doc: &'a [u8], key: &str) -> &'a str {
    get(doc, key).and_then(|e| e.str()).unwrap_or("")
}

impl Known {
    async fn load(c: &mut Conn) -> Result<Self> {
        let mut k = Known::default();
        let r = ask(c, &admin(Build::default().int("listDatabases", 1).bool("nameOnly", true))).await?;
        let names = get(&r, "databases").and_then(|d| d.array()).context("no list of databases")?;
        for db in elems(names).map(|d| text(d.val, "name")).filter(|d| !matches!(*d, "admin" | "config" | "local")) {
            for x in list(c, Build::default().int("listCollections", 1), db).await? {
                k.learn(db, &x);
            }
        }
        Ok(k)
    }
    fn learn(&mut self, db: &str, x: &[u8]) {
        let name = shape::full(db, text(x, "name"));
        let none: &[u8] = &[5, 0, 0, 0, 0];
        let options = get(x, "options").and_then(|o| o.doc()).unwrap_or(none);
        // The oldest documents of a capped collection disappear without an event.
        if get(options, "collation").is_some() || get(options, "capped").is_some_and(|c| c.yes()) {
            self.loose.insert(name.clone());
        }
        match text(x, "type") {
            "timeseries" => drop(self.series.insert(name)),
            "view" => {
                let (reads, known) = shape::view(db, options);
                for t in reads {
                    self.catalog.views.entry(t).or_default().push(name.clone());
                }
                if !known {
                    self.catalog.blind.push(name);
                }
            }
            _ => {}
        }
    }
}

/// A number for the rights of each user.
async fn rights(c: &mut Conn) -> Result<HashMap<String, u64>> {
    let r = ask(c, &admin(Build::default().doc("usersInfo", &Build::default().bool("forAllDBs", true).end()))).await?;
    let hash = |b: &[u8]| xxhash_rust::xxh3::xxh3_64(b);
    let users = get(&r, "users").and_then(|u| u.array()).context("no list of users")?;
    // For all databases there is no such question about roles. A role gets others from `admin` or its own database only.
    let of = |u: Elem| get(u.val, "roles").and_then(|r| r.array().map(|a| a.to_vec()));
    let given: Vec<Vec<u8>> = elems(users).filter_map(of).collect();
    let mut dbs: BTreeSet<&str> = given.iter().flat_map(|g| elems(g)).map(|g| text(g.val, "db")).collect();
    dbs.insert("admin");
    let mut roles = 0;
    for db in dbs {
        let b = Build::default().int("rolesInfo", 1).bool("showPrivileges", true).str("$db", db);
        let r = ask(c, &b.end()).await?;
        roles = hash(&[roles, get(&r, "roles").map_or(0, |r| hash(r.val))].map(u64::to_le_bytes).concat());
    }
    let one = |u: Elem| {
        let (name, db) = (text(u.val, "user"), text(u.val, "db"));
        let of = |k: &str| get(u.val, k).map_or(0, |e| hash(e.val));
        // The `userId` is another one when the user was created anew.
        let n =
            hash(&[roles, of("roles"), of("userId"), of("authenticationRestrictions")].map(u64::to_le_bytes).concat());
        (super::login::short(name, db), n)
    };
    Ok(elems(users).map(one).collect())
}

/// Follow all changes until something goes wrong.
pub async fn read(me: &mut Announcer) -> Result<Infallible> {
    let app = me.app.clone();
    me.place = None;
    let server = app.backend.servers.primary(Duration::from_secs(5)).await?;
    tokio::select! {
        r = from(me, &app, &server) => r,
        _ = app.backend.servers.moved(&server) => bail!("another server is the primary now"),
    }
}

async fn from(me: &mut Announcer, app: &Arc<App>, server: &Arc<Server>) -> Result<Infallible> {
    let (user, pw) = app.cfg.invalidation_account(&server.address);
    me.beat.server = server.address.clone();
    let mut side = login(&app.backend, server, &user, &pw).await?;
    let first = side.hello.clone();
    let side = &mut side.c;
    let sharded = text(&first, "msg") == "isdbgrid";
    ensure!(
        sharded || !text(&first, "setName").is_empty(),
        "{} is a single server without a log: make it a replica set with one member (replication.replSetName, then \
         rs.initiate()), or use invalidation.writes",
        server.address
    );
    ensure!(sharded || get(&first, "isWritablePrimary").is_some_and(|p| p.yes()), "{} is no primary", server.address);

    let wake = Arc::new(Notify::new());
    let mut all: BTreeMap<String, Followed> = BTreeMap::new();
    let mut known = Known::load(side).await.context("reading the list of collections")?;
    me.beat.unknown_views = known.catalog.blind.len() as u64;
    let mut users = rights(side).await;
    if let Err(e) = &users {
        tracing::warn!(
            "{}: privileges that a user loses are noticed only when results end: {e:#}. The account needs a role \
             with the actions viewUser on the cluster, and viewRole on all databases",
            app.cfg.cluster
        );
    }
    let (mut look, mut cycle, mut last) = (Instant::now(), Instant::now(), Instant::now());
    let (mut who, mut untracked) = (last + USERS, last);
    let mut primaries = String::new();
    let mut counted = last;
    // Announced again: who reads from a secondary, or started to look at old data just now.
    let mut again: VecDeque<Instant> = VecDeque::new();
    let fallback = Duration::from_millis(app.cfg.invalidation.fallback_ttl.0.max(1_000));
    loop {
        let next = again.front().map_or(cycle, |a| cycle.min(*a));
        tokio::select! {
            _ = wake.notified() => {}
            _ = tokio::time::sleep_until(next.into()) => {}
        }
        // Many small changes together.
        tokio::time::sleep_until((last + Duration::from_millis(5)).into()).await;
        last = Instant::now();
        let mut everything = false;
        if cycle <= last {
            cycle = last + Duration::from_secs(1);
            // What was written just before a change of the primary can be undone, and no event says so.
            if sharded {
                let now = shard_primaries(side).await?;
                everything |= std::mem::replace(&mut primaries, now.clone()) != now;
            } else {
                let h = ask(side, &admin(Build::default().int("hello", 1))).await?;
                let same = |k: &str| get(&h, k).map(|e| e.val.to_vec()) == get(&first, k).map(|e| e.val.to_vec());
                let first = get(&h, "isWritablePrimary").is_some_and(|p| p.yes());
                ensure!(first && same("electionId") && same("setName"), "the primary has changed");
            }
        }
        if look <= last {
            look = last + SHARDS;
            let found = if sharded { shards(side).await? } else { vec![String::new()] };
            let before = all.len();
            all.retain(|s, _| found.contains(s));
            everything |= all.len() != before;
            for s in found {
                all.entry(s.clone()).or_insert_with(|| follow(app, server, &user, &pw, s, &wake));
            }
        }

        let (mut changed, mut ddl) = (BTreeMap::<String, Option<BTreeSet<u64>>>::new(), false);
        for f in all.values() {
            let mut s = f.feed.state.lock();
            if std::mem::take(&mut s.fresh) {
                everything = true;
                again.push_back(last + Duration::from_secs(1));
            }
            everything |= std::mem::take(&mut s.all);
            ddl |= std::mem::take(&mut s.ddl);
            for (t, docs) in std::mem::take(&mut s.changed) {
                merge(&mut changed, t, docs);
            }
        }
        if again.front().is_some_and(|t| *t <= last) {
            again.pop_front();
            everything = true;
        }
        let mut names = expand(&known, &changed);
        if ddl {
            known = Known::load(side).await.context("reading the list of collections")?;
            me.beat.unknown_views = known.catalog.blind.len() as u64;
            names.extend(expand(&known, &changed));
        }
        if who <= last {
            who = last + USERS;
            if let (Ok(old), Ok(new)) = (&users, rights(side).await) {
                names.extend(old.iter().filter(|(u, n)| new.get(*u) != Some(*n)).map(|(u, _)| format!("{USER}{u}")));
                users = Ok(new);
            }
        }
        if untracked <= last {
            untracked = last + fallback;
            if all.values().any(|f| !f.feed.state.lock().series) {
                names.extend(known.series.iter().cloned());
            }
        }
        if everything {
            names.retain(|n| n.starts_with(USER));
            names.insert(ALL.to_string());
        }
        let sum = |f: fn(&State) -> u64| all.values().map(|x| f(&x.feed.state.lock())).sum();
        (me.beat.transactions, me.beat.bytes) = (sum(|s| s.events), sum(|s| s.bytes));
        if !names.is_empty() {
            me.announce(names.into_iter().collect()).await?;
        }
        // Only after everything that was read by then has been announced.
        let good = |f: &Followed| {
            let s = f.feed.state.lock();
            s.good.filter(|_| s.up)
        };
        if last > counted + Duration::from_secs(1) {
            let why: Vec<String> = all
                .iter()
                .filter(|(_, f)| good(f).is_none_or(|t| t.elapsed() > LATE))
                .map(|(s, f)| {
                    let why = f.feed.state.lock().why.clone();
                    let why = if why.is_empty() { "reading is late".into() } else { why };
                    if s.is_empty() { why } else { format!("shard {s}: {why}") }
                })
                .collect();
            if let Some(t) = all.values().map(good).min().flatten().filter(|_| why.is_empty()) {
                if t > counted {
                    counted = t;
                    me.beat.n += 1;
                }
                me.beat.problem = None;
            } else if !why.is_empty() {
                me.beat.problem = Some(why.join("; "));
            }
            me.announce(vec![]).await?;
        }
    }
}

fn merge(to: &mut BTreeMap<String, Option<BTreeSet<u64>>>, coll: String, docs: Option<BTreeSet<u64>>) {
    let old = to.entry(coll).or_insert(Some(BTreeSet::new()));
    match (old.as_mut(), docs) {
        (Some(a), Some(b)) => a.extend(b),
        _ => *old = None,
    }
}

/// All names under which the changes can be seen.
fn expand(known: &Known, changed: &BTreeMap<String, Option<BTreeSet<u64>>>) -> BTreeSet<String> {
    // If the list gets too long, the collections with the most changes are announced as a whole.
    let mut sizes: Vec<usize> = changed.values().flatten().map(|d| d.len()).collect();
    sizes.sort_unstable();
    let mut sum = 0;
    let most = sizes.iter().take_while(|n| (sum += *n, sum <= MAX_LIST / 2).1).last().copied().unwrap_or(0);
    let c = Changed { tables: changed.keys().map(|t| (t.clone(), false)).collect(), ..Default::default() };
    let mut names = BTreeSet::new();
    for n in known.catalog.expand(&c) {
        match changed.get(&n) {
            Some(Some(docs)) if docs.len() <= most && !known.loose.contains(&n) => {
                names.extend(docs.iter().map(|d| format!("{n}{DOC}{d:016x}")));
            }
            // Or a view of something that has changed.
            _ => drop(names.insert(n)),
        }
    }
    names
}

async fn shards(c: &mut Conn) -> Result<Vec<String>> {
    let r = ask(c, &admin(Build::default().int("listShards", 1))).await?;
    let all = get(&r, "shards").and_then(|s| s.array()).context("no list of shards")?;
    Ok(elems(all).map(|s| text(s.val, "_id").to_string()).collect())
}
/// The primary of each shard, as `mongos` knows it.
async fn shard_primaries(c: &mut Conn) -> Result<String> {
    let r = ask(c, &admin(Build::default().int("connPoolStats", 1))).await?;
    let sets = get(&r, "replicaSets").and_then(|s| s.doc()).context("no state of the shards")?;
    let mut all = vec![];
    for s in elems(sets) {
        for h in get(s.val, "hosts").and_then(|h| h.array()).iter().flat_map(|a| elems(a)) {
            if get(h.val, "ismaster").is_some_and(|p| p.yes()) {
                all.push(format!("{}={}", String::from_utf8_lossy(s.key), text(h.val, "addr")));
            }
        }
    }
    all.sort();
    Ok(all.join(" "))
}

fn follow(app: &Arc<App>, server: &Arc<Server>, user: &str, pw: &str, shard: String, wake: &Arc<Notify>) -> Followed {
    let feed = Arc::new(Feed::default());
    feed.state.lock().why = "connecting".into();
    let (app, server, f, wake) = (app.clone(), server.clone(), feed.clone(), wake.clone());
    let (user, pw) = (user.to_string(), pw.to_string());
    let task = Abort(tokio::spawn(async move {
        let mut pause = 1;
        loop {
            let Err(e) = one(&app, &server, &user, &pw, &shard, &f, &wake).await;
            let was = {
                let mut s = f.state.lock();
                (s.why, s.good) = (format!("{e:#}"), None);
                std::mem::take(&mut s.up)
            };
            wake.notify_one();
            pause = if was { 1 } else { (pause * 2).min(30) };
            tracing::warn!("{}: following changes of {} {shard}: {e:#}", app.cfg.cluster, server.address);
            tokio::time::sleep(Duration::from_secs(pause)).await;
        }
    }));
    Followed { feed, _task: task }
}

/// The command for a stream. `series`: also what happens inside of time series.
fn start(shard: &str, series: bool) -> Vec<u8> {
    let options = Build::default().bool("allChangesForCluster", true).bool("showExpandedEvents", true);
    let options = if series { options.bool("showSystemEvents", true) } else { options };
    let yes = ["operationType", "ns", "to", "documentKey", "clusterTime"];
    let fields = yes.iter().fold(Build::default(), |b, k| b.int(k, 1));
    let stage = |name: &str, d: Build| Build::default().doc(name, &d.end()).end();
    // An array is a document with numbers as names.
    let p = Build::default().doc("0", &stage("$changeStream", options)).doc("1", &stage("$project", fields)).end();
    let b = Build::default().int("aggregate", 1).raw(&[&b"\x04pipeline\0"[..], &p].concat());
    let b = b.doc("cursor", &Build::default().end());
    admin(if shard.is_empty() { b } else { b.doc("$_passthroughToShard", &Build::default().str("shard", shard).end()) })
}

/// Follow one stream until something goes wrong.
async fn one(
    app: &Arc<App>,
    server: &Arc<Server>,
    user: &str,
    pw: &str,
    shard: &str,
    feed: &Feed,
    wake: &Notify,
) -> Result<Infallible> {
    let mut c = login(&app.backend, server, user, pw).await?.c;
    // Neither of both options is documented. Without them, it still works, but less well.
    let (mut r, mut series, mut ordered) = (Err(anyhow::anyhow!("")), false, false);
    for (one, with) in [(shard, true), (shard, false), ("", true), ("", false)] {
        r = ask(&mut c, &start(one, with)).await;
        (series, ordered) = (with, one != shard);
        match &r {
            Ok(_) => break,
            Err(e) => tracing::debug!("{}: change stream {one:?}, {with}: {e:#}", app.cfg.cluster),
        }
    }
    let mut r = r.context("opening a change stream")?;
    if ordered {
        tracing::warn!("{}: {ORDERED}", app.cfg.cluster);
    }
    {
        let mut s = feed.state.lock();
        (s.up, s.fresh, s.series) = (true, true, series);
        s.why = if ordered { ORDERED.into() } else { String::new() };
    }
    wake.notify_one();
    // (When, logical time then), and when we asked for what comes next.
    let (mut target, mut asked) = ((Instant::now(), now(&r)), Instant::now());
    loop {
        let cursor = get(&r, "cursor").and_then(|c| c.doc()).context("no cursor")?;
        let part = get(cursor, "firstBatch").or_else(|| get(cursor, "nextBatch")).and_then(|a| a.array());
        let id = get(cursor, "id").and_then(|i| i.int()).unwrap_or(0);
        let (mut any, upto) = (false, upto(cursor));
        {
            let mut s = feed.state.lock();
            for e in part.iter().flat_map(|a| elems(a)) {
                any = true;
                s.event(e.val);
            }
            if upto >= target.1 + APART {
                s.good = s.good.max(Some(target.0));
                target = (asked, now(&r));
            }
            s.bytes += r.len() as u64;
            // It has waited, and there was nothing. (If shards are put in order, that may only mean: not yet.)
            if !any && !ordered {
                s.good = Some(asked);
                target = (asked, now(&r));
            }
        }
        if any {
            wake.notify_one();
        }
        if id == 0 {
            bail!("the stream has ended");
        }
        let b = Build::default().long("getMore", id).str("collection", "$cmd.aggregate").int("maxTimeMS", WAIT_MS);
        asked = Instant::now();
        r = tokio::time::timeout(Duration::from_secs(20), ask(&mut c, &admin(b))).await.context("no answer")??;
    }
}

/// Seconds of a logical time.
fn time(e: Option<Elem>) -> u32 {
    e.filter(|e| e.t == 17).map_or(0, |e| u32::from_le_bytes(e.val[4..8].try_into().unwrap()))
}
/// How far the stream is: this time is in the place to go on from, `82` and the seconds.
fn upto(cursor: &[u8]) -> u32 {
    let token = get(cursor, "postBatchResumeToken").and_then(|t| get(t.doc()?, "_data")?.str());
    token.and_then(|t| u32::from_str_radix(t.strip_prefix("82")?.get(..8)?, 16).ok()).unwrap_or(0)
}
fn now(r: &[u8]) -> u32 {
    time(get(r, "$clusterTime").and_then(|c| get(c.doc()?, "clusterTime")))
}

impl State {
    fn event(&mut self, e: &[u8]) {
        self.events += 1;
        let ns = |k: &str| {
            let d = get(e, k)?.doc()?;
            let coll = text(d, "coll");
            let coll = coll.strip_prefix("system.buckets.").unwrap_or(coll);
            Some((shape::full(text(d, "db"), coll), coll.is_empty(), coll != text(d, "coll")))
        };
        let Some((name, whole_db, series)) = ns("ns") else {
            self.all = true;
            return;
        };
        let doc = || get(get(e, "documentKey")?.doc()?, "_id").and_then(|i| shape::document(&i));
        match text(e, "operationType") {
            // There was one for each of its collections before.
            "dropDatabase" => self.ddl = true,
            _ if whole_db => (self.all, self.ddl) = (true, true),
            // The definitions of views: the `_id` is the full name.
            _ if name.ends_with(".system.views") => {
                self.ddl = true;
                match get(e, "documentKey").and_then(|d| Some(get(d.doc()?, "_id")?.str()?.to_lowercase())) {
                    Some(view) => merge(&mut self.changed, view, None),
                    None => self.all = true,
                }
            }
            "insert" | "update" | "replace" | "delete" => {
                // An `_id` that is a document or an array can't be what a query for a simple value finds. But a decimal
                // number can.
                let docs = if series { None } else { doc().map(|d| BTreeSet::from([d])) };
                merge(&mut self.changed, name, docs);
            }
            // The data is the same.
            "createIndexes" | "dropIndexes" | "startIndexBuild" | "commitIndexBuild" | "abortIndexBuild" => {}
            _ => {
                self.ddl = true;
                merge(&mut self.changed, name, None);
                if let Some((to, ..)) = ns("to") {
                    merge(&mut self.changed, to, None);
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn event(kind: &str, db: &str, coll: &str, id: Option<i32>) -> Vec<u8> {
        let b = Build::default().str("operationType", kind);
        let b = b.doc("ns", &Build::default().str("db", db).str("coll", coll).end());
        match id {
            Some(i) => b.doc("documentKey", &Build::default().int("_id", i).end()),
            None => b,
        }
        .end()
    }

    #[test]
    fn events() {
        let mut s = State::default();
        s.event(&event("insert", "Shop", "Items", Some(5)));
        s.event(&event("update", "Shop", "Items", Some(6)));
        s.event(&event("insert", "shop", "system.buckets.Temp", Some(1)));
        s.event(&event("createIndexes", "shop", "other", None));
        assert!(!s.ddl && !s.all);
        assert_eq!(s.changed.len(), 2);
        assert_eq!(s.changed["shop.items"].as_ref().unwrap().len(), 2);
        assert_eq!(s.changed["shop.temp"], None);
        let mut k = Known::default();
        k.catalog.views.insert("shop.items".into(), vec!["shop.view".into()]);
        let n = expand(&k, &s.changed);
        assert_eq!(n.len(), 4, "{n:?}");
        assert!(n.contains("shop.view") && n.contains("shop.temp") && !n.contains("shop.items"));
        k.loose.insert("shop.items".into());
        assert!(expand(&k, &s.changed).contains("shop.items"));
        // Many of one: the others stay what they are.
        (0..1000).for_each(|i| s.event(&event("insert", "shop", "big", Some(i))));
        k.loose.clear();
        let n = expand(&k, &s.changed);
        assert!(n.contains("shop.big") && !n.contains("shop.items"), "{n:?}");
        s.event(&event("drop", "shop", "items", None));
        assert!(s.ddl && s.changed["shop.items"].is_none());
        s.event(&event("dropDatabase", "shop", "", None));
        assert!(!s.all);
        s.event(&event("new kind", "shop", "", None));
        assert!(s.all);
    }
}
