//! What a command is about: its pattern, and the collections that it reads or writes.

use super::bson::{ARRAY, BOOL, DOC, Elem, INT32, INT64, docs, elems, get};
use super::wire::Msg;
use crate::sql::{Block, Directive, Kind, Shape, parse_directive};
use std::fmt::Write;

/// Deeper than servers allow.
const DEEP: usize = 200;

/// What stays in the text of a pattern.
#[derive(Clone, Copy, PartialEq)]
enum Keep {
    /// Names of fields and operators.
    Names,
    /// Also what refers to fields: "$price".
    Fields,
    /// Also 1, 0, -1, true and false: in a sort order or a projection.
    Flags,
    /// The same where the order of the fields counts, too.
    Order,
    /// Also words: names of collections.
    Words,
}

fn key(out: &mut String, k: &[u8]) {
    let k = String::from_utf8_lossy(k);
    let plain = |c: char| c.is_alphanumeric() || c == '_' || c == '$';
    if !k.is_empty() && k.chars().all(plain) { out.push_str(&k) } else { write!(out, "{k:?}").unwrap() }
}

fn value(out: &mut String, e: &Elem, keep: Keep, depth: usize) {
    if depth > DEEP {
        out.push('?');
        return;
    }
    let n = e.int().filter(|n| matches!(e.t, INT32 | INT64 | 1) && (-1..=1).contains(n));
    let flags = matches!(keep, Keep::Flags | Keep::Order);
    match (e.t, e.str()) {
        (DOC, _) => doc(out, e.val, keep, depth + 1),
        (ARRAY, _) => list(out, e.val, |out, x| value(out, &x, keep, depth + 1)),
        (_, Some(s)) if keep == Keep::Words || keep != Keep::Names && s.starts_with('$') => {
            write!(out, "{s:?}").unwrap()
        }
        (BOOL, _) if flags => out.push_str(if e.yes() { "true" } else { "false" }),
        _ if flags && n.is_some() => write!(out, "{}", n.unwrap()).unwrap(),
        _ => out.push('?'),
    }
}

/// Without repetitions, so that the number of values does not matter.
fn list(out: &mut String, b: &[u8], mut each: impl FnMut(&mut String, Elem)) {
    out.push('[');
    let (mut last, mut first) = (0..0, true);
    for e in elems(b) {
        let back = out.len();
        if !first {
            out.push_str(", ");
        }
        let from = out.len();
        each(out, e);
        if !first && out[last.clone()] == out[from..] {
            out.truncate(back);
        } else {
            last = from..out.len();
        }
        first = false;
    }
    out.push(']');
}

/// By name. In some languages, such as Go, the fields of a map come in another order each time.
fn sorted(b: &[u8]) -> Vec<Elem<'_>> {
    let mut v: Vec<Elem> = elems(b).collect();
    v.sort_by_key(|e| e.key);
    v
}

fn doc(out: &mut String, b: &[u8], keep: Keep, depth: usize) {
    out.push('{');
    let all = if keep == Keep::Order { elems(b).collect() } else { sorted(b) };
    for (i, e) in all.into_iter().enumerate() {
        if i > 0 {
            out.push_str(", ");
        }
        key(out, e.key);
        out.push_str(": ");
        let keep = match e.key {
            b"$expr" => Keep::Fields,
            b"$literal" => Keep::Names,
            // Inside of an expression, numbers are values.
            k if matches!(keep, Keep::Flags | Keep::Order) && k.starts_with(b"$") => Keep::Fields,
            _ => keep,
        };
        value(out, &e, keep, depth);
    }
    out.push('}');
}

fn pipeline(out: &mut String, b: &[u8], depth: usize) {
    if depth > DEEP {
        return out.push('?');
    }
    list(out, b, |out, stage| {
        let Some(e) = stage.doc().and_then(|d| elems(d).next()) else { return out.push('?') };
        out.push('{');
        key(out, e.key);
        out.push_str(": ");
        match (e.key, e.doc()) {
            (b"$match", _) => value(out, &e, Keep::Names, depth),
            (b"$sort", _) => value(out, &e, Keep::Order, depth),
            (b"$project" | b"$unset", _) => value(out, &e, Keep::Flags, depth),
            (b"$facet" | b"$lookup" | b"$unionWith" | b"$graphLookup" | b"$merge", Some(d)) => {
                out.push('{');
                for (i, x) in sorted(d).into_iter().enumerate() {
                    if i > 0 {
                        out.push_str(", ");
                    }
                    key(out, x.key);
                    out.push_str(": ");
                    match x.array().filter(|_| e.key == b"$facet" || x.key == b"pipeline") {
                        Some(p) => pipeline(out, p, depth + 1),
                        None if x.key == b"let" || x.key == b"startWith" => value(out, &x, Keep::Fields, depth),
                        None if x.key == b"restrictSearchWithMatch" => value(out, &x, Keep::Names, depth),
                        None => value(out, &x, Keep::Words, depth),
                    }
                }
                out.push('}');
            }
            (b"$lookup" | b"$unionWith" | b"$out" | b"$merge" | b"$count" | b"$unwind", _) => {
                value(out, &e, Keep::Words, depth)
            }
            _ => value(out, &e, Keep::Fields, depth),
        }
        out.push('}');
    });
}

/// Not part of the pattern, nor of what decides about the result. `readConcern` is looked at separately.
const ASIDE: [&[u8]; 9] = [
    b"lsid",
    b"$clusterTime",
    b"txnNumber",
    b"startTransaction",
    b"autocommit",
    b"comment",
    b"maxTimeMS",
    b"$readPreference",
    b"readConcern",
];

/// The first document of what a command writes, which can be in its body or beside it.
fn first<'a>(m: &'a Msg, name: &str) -> Option<&'a [u8]> {
    match m.lists.iter().find(|l| l.0 == name.as_bytes()) {
        Some(l) => docs(&l.1).next(),
        None => elems(m.get(name)?.array()?).next()?.doc(),
    }
}

fn update(out: &mut String, u: Option<Elem>) {
    match u {
        Some(u) if u.array().is_some() => pipeline(out, u.val, 0),
        Some(u) if u.doc().and_then(|d| elems(d).next()).is_some_and(|e| e.key.starts_with(b"$")) => {
            value(out, &u, Keep::Names, 0)
        }
        _ => out.push_str("{...}"),
    }
}

/// The namespaces of a bulkWrite.
fn spaces(m: &Msg) -> Vec<String> {
    let of = |d: &[u8]| get(d, "ns").and_then(|n| n.str()).unwrap_or("?").to_string();
    match m.lists.iter().find(|l| l.0 == b"nsInfo"[..]) {
        Some(l) => docs(&l.1).map(of).collect(),
        None => m.get("nsInfo").and_then(|a| a.array()).iter().flat_map(|a| elems(a)).map(|e| of(e.val)).collect(),
    }
}

/// The pattern in the way of the shell: `shop.items.find({price: {$gt: ?}}).sort({name: 1})`.
pub fn text(m: &Msg) -> String {
    let c = m.command();
    let mut out = String::with_capacity(200);
    let name = String::from_utf8_lossy(c.key);
    write!(out, "{}.", m.db()).unwrap();
    if let Some(coll) = c.str().filter(|_| !matches!(c.key, b"renameCollection" | b"explain")) {
        write!(out, "{coll}.").unwrap();
    }
    write!(out, "{name}(").unwrap();
    let mut done: &[&[u8]] = &[];
    let empty: &[u8] = &[5, 0, 0, 0, 0];
    let part = |k: &str| m.get(k).and_then(|e| e.doc()).unwrap_or(empty);
    match c.key {
        b"find" => {
            doc(&mut out, part("filter"), Keep::Names, 0);
            out.push(')');
            for (k, name) in [("projection", "project"), ("sort", "sort")] {
                if let Some(e) = m.get(k).filter(|e| e.val != empty) {
                    write!(out, ".{name}(").unwrap();
                    value(&mut out, &e, if k == "sort" { Keep::Order } else { Keep::Flags }, 0);
                    out.push(')');
                }
            }
            for k in ["skip", "limit"] {
                if m.get(k).is_some_and(|e| e.yes()) {
                    write!(out, ".{k}(?)").unwrap();
                }
            }
            done = &[b"filter", b"projection", b"sort", b"skip", b"limit"];
        }
        b"aggregate" => {
            pipeline(&mut out, m.get("pipeline").and_then(|e| e.array()).unwrap_or(empty), 0);
            out.push(')');
            done = &[b"pipeline", b"cursor"];
        }
        b"count" | b"distinct" => {
            if let Some(k) = m.get("key").and_then(|k| k.str()) {
                write!(out, "{k:?}, ").unwrap();
            }
            doc(&mut out, part("query"), Keep::Names, 0);
            out.push(')');
            for k in ["skip", "limit"] {
                if m.get(k).is_some_and(|e| e.yes()) {
                    write!(out, ".{k}(?)").unwrap();
                }
            }
            done = &[b"query", b"key", b"skip", b"limit"];
        }
        b"update" | b"delete" => {
            let x = first(m, if c.key == b"update" { "updates" } else { "deletes" }).unwrap_or(empty);
            doc(&mut out, get(x, "q").and_then(|q| q.doc()).unwrap_or(empty), Keep::Names, 0);
            if c.key == b"update" {
                out.push_str(", ");
                update(&mut out, get(x, "u"));
            }
            out.push(')');
        }
        b"findAndModify" | b"findandmodify" => {
            doc(&mut out, part("query"), Keep::Names, 0);
            out.push_str(", ");
            if m.get("remove").is_some_and(|e| e.yes()) {
                out.push_str("remove");
            } else {
                update(&mut out, m.get("update"));
            }
            out.push(')');
        }
        b"bulkWrite" => {
            write!(out, "[{}])", spaces(m).join(", ")).unwrap();
        }
        b"renameCollection" => {
            let to = m.get("to").and_then(|t| t.str()).unwrap_or("?");
            write!(out, "{:?}, {to:?})", c.str().unwrap_or("?")).unwrap();
        }
        _ => out.push(')'),
    }
    // Options that change what the query does.
    if matches!(c.key, b"find" | b"aggregate" | b"count" | b"distinct") {
        let plain: [&[u8]; 6] = [b"$db", b"batchSize", b"singleBatch", b"allowDiskUse", b"noCursorTimeout", b"fields"];
        let aside = |k: &[u8]| done.contains(&k) || ASIDE.contains(&k) || plain.contains(&k);
        for e in elems(&m.body).skip(1).filter(|e| !aside(e.key)) {
            out.push('.');
            key(&mut out, e.key);
            out.push('(');
            let keep = if matches!(e.key, b"hint" | b"collation") { Keep::Order } else { Keep::Names };
            value(&mut out, &e, keep, 0);
            out.push(')');
        }
    }
    out
}

/// The name of a collection, for rules and changes: in lower case as with SQL, which can only end too many results.
pub fn full(db: &str, coll: &str) -> String {
    format!("{db}.{coll}").to_lowercase()
}

/// A number for an `_id`, the same for all values that the server takes for equal. None = there may be others.
pub fn document(id: &Elem) -> Option<u64> {
    let n = id.int().filter(|n| id.t != 1 || id.val == (*n as f64).to_le_bytes());
    let hash = |t: u8, v: &[u8]| xxhash_rust::xxh3::xxh3_64_with_seed(v, t as u64);
    match (id.t, n) {
        (_, Some(n)) => Some(hash(1, &n.to_le_bytes())),
        // -0.0 is 0.
        (1, None) if id.val == (-0.0f64).to_le_bytes() => Some(hash(1, &[0; 8])),
        (1 | 2 | 5 | 7 | 8 | 9 | 17, None) => Some(hash(id.t, id.val)),
        _ => None,
    }
}

/// At most so many in a list.
const MAX_IDS: usize = 100;

/// The documents that a query reads, if it can't read any others: `_id` is one value, or in a list of them. Empty = it
/// may read all of the collection.
pub fn documents(cmd: &[u8]) -> Vec<u64> {
    let of = |filter: &[u8]| -> Option<Vec<u64>> {
        let id = get(filter, "_id")?;
        let Some(d) = id.doc() else { return Some(vec![document(&id)?]) };
        let op = elems(d).next().filter(|_| elems(d).count() == 1)?;
        match op.key {
            b"$eq" => Some(vec![document(&op)?]),
            b"$in" => {
                let all = elems(op.array()?);
                let v: Option<Vec<u64>> = all.take(MAX_IDS + 1).map(|e| document(&e)).collect();
                v.filter(|v| v.len() <= MAX_IDS)
            }
            _ => None,
        }
    };
    let find = || {
        let c = elems(cmd).next()?;
        // Other rules for what is equal.
        if c.str().is_none() || get(cmd, "collation").is_some() {
            return None;
        }
        match c.key {
            b"find" => of(get(cmd, "filter")?.doc()?),
            b"count" | b"distinct" => of(get(cmd, "query")?.doc()?),
            b"aggregate" => {
                let mut ids = None;
                for (i, s) in elems(get(cmd, "pipeline")?.array()?).enumerate() {
                    let s = elems(s.doc()?).next()?;
                    match s.key {
                        b"$match" if i == 0 => ids = of(s.doc()?),
                        b"$match" | b"$project" | b"$set" | b"$addFields" | b"$unset" | b"$limit" | b"$skip"
                        | b"$sort" | b"$group" | b"$unwind" | b"$count" | b"$replaceRoot" | b"$replaceWith" => {}
                        _ => return None,
                    }
                }
                ids
            }
            _ => None,
        }
    };
    find().unwrap_or_default()
}

struct Look<'a> {
    db: &'a str,
    reads: Vec<String>,
    writes: Vec<String>,
    unknown: bool,
    block: Option<Block>,
    nondeterministic: bool,
}
impl Look<'_> {
    /// A collection as stages name it: its name, or `{db: , coll: }`.
    fn named(&self, e: Option<Elem>) -> Option<String> {
        let e = e?;
        match e.doc() {
            Some(d) => {
                let of = |k: &str| get(d, k).and_then(|x| x.str());
                Some(full(of("db").unwrap_or(self.db), of("coll")?))
            }
            None => Some(full(self.db, e.str()?)),
        }
    }
    fn read(&mut self, e: Option<Elem>) {
        match self.named(e) {
            Some(n) => self.reads.push(n),
            None => self.unknown = true,
        }
    }
    fn write(&mut self, e: Option<Elem>) {
        // If it is not known which, there is an empty name.
        let n = self.named(e).unwrap_or_default();
        self.writes.push(n);
    }
    fn stages(&mut self, p: Option<Elem>, depth: usize) {
        let Some(p) = p.and_then(|p| p.array()).filter(|_| depth < DEEP) else {
            self.unknown = true;
            return;
        };
        for e in elems(p).filter_map(|s| elems(s.doc()?).next()) {
            let of = |k: &str| get(e.doc()?, k);
            match e.key {
                b"$lookup" => {
                    // Without a collection, its pipeline starts with $documents.
                    if of("from").is_some() {
                        self.read(of("from"));
                    }
                    if of("pipeline").is_some() {
                        self.stages(of("pipeline"), depth + 1);
                    }
                }
                b"$graphLookup" => self.read(of("from")),
                b"$unionWith" if e.doc().is_some() => {
                    if let Some(c) = of("coll") {
                        self.read(Some(c));
                    }
                    if of("pipeline").is_some() {
                        self.stages(of("pipeline"), depth + 1);
                    }
                }
                b"$unionWith" => self.read(Some(e)),
                b"$facet" => elems(e.doc().unwrap_or(&[])).for_each(|f| self.stages(Some(f), depth + 1)),
                b"$out" => self.write(Some(e)),
                b"$merge" => self.write(if e.doc().is_some() { of("into") } else { Some(e) }),
                // About the server and not about data.
                b"$changeStream"
                | b"$currentOp"
                | b"$listSessions"
                | b"$listLocalSessions"
                | b"$indexStats"
                | b"$collStats"
                | b"$planCacheStats"
                | b"$shardedDataDistribution"
                | b"$querySettings"
                | b"$queryStats"
                | b"$listSampledQueries"
                | b"$listSearchIndexes"
                | b"$listClusterCatalog" => self.block = Some(Block::NotSelect),
                b"$sample" => self.nondeterministic = true,
                _ => {}
            }
        }
    }
    /// What gives another result each time, at any depth.
    fn changing(&mut self, b: &[u8], depth: usize) {
        if depth > DEEP {
            self.nondeterministic = true;
            return;
        }
        for e in elems(b) {
            let op = matches!(e.key, b"$rand" | b"$where" | b"$function" | b"$accumulator");
            let now = |s: &str| s.starts_with("$$NOW") || s.starts_with("$$CLUSTER_TIME");
            self.nondeterministic |= op || e.str().is_some_and(now);
            if matches!(e.t, DOC | ARRAY) {
                self.changing(e.val, depth + 1);
            }
        }
    }
}

/// What a view reads, and whether that is all.
pub fn view(db: &str, options: &[u8]) -> (Vec<String>, bool) {
    let mut l = Look { db, reads: vec![], writes: vec![], unknown: false, block: None, nondeterministic: false };
    l.read(get(options, "viewOn"));
    l.stages(get(options, "pipeline"), 0);
    (l.reads, !l.unknown)
}

/// Commands that change no data and no rights.
const HARMLESS: &[&str] = &[
    "abortTransaction",
    "buildInfo",
    "buildinfo",
    "collStats",
    "commitTransaction",
    "connPoolStats",
    "connectionStatus",
    "createIndexes",
    "currentOp",
    "dataSize",
    "dbHash",
    "dbStats",
    "dbstats",
    "dropIndexes",
    "endSessions",
    "explain",
    "features",
    "getClusterParameter",
    "getCmdLineOpts",
    "getDefaultRWConcern",
    "getLog",
    "getMore",
    "getParameter",
    "getShardMap",
    "hostInfo",
    "killAllSessions",
    "killCursors",
    "killOp",
    "killSessions",
    "listCollections",
    "listCommands",
    "listDatabases",
    "listIndexes",
    "listShards",
    "lockInfo",
    "ping",
    "profile",
    "refreshSessions",
    "replSetGetConfig",
    "replSetGetStatus",
    "rolesInfo",
    "serverStatus",
    "startSession",
    "top",
    "usersInfo",
    "validate",
    "whatsmyuri",
];

/// For writes, `tables` has what is written; if that is not known, `tables_unknown` is set.
pub fn shape(m: &Msg) -> Shape {
    let c = m.command();
    let mut l =
        Look { db: m.db(), reads: vec![], writes: vec![], unknown: false, block: None, nondeterministic: false };
    let select = matches!(c.key, b"find" | b"aggregate" | b"count" | b"distinct");
    let mut kind = if select { Kind::Select } else { Kind::Write };
    match c.key {
        // `aggregate: 1` is about no collection.
        b"aggregate" if c.str().is_none() => l.stages(m.get("pipeline"), 0),
        b"find" | b"count" | b"distinct" | b"aggregate" => {
            l.read(Some(c));
            if c.key == b"aggregate" {
                l.stages(m.get("pipeline"), 0);
            }
        }
        b"insert" | b"update" | b"delete" | b"findAndModify" | b"findandmodify" | b"drop" | b"create" | b"collMod"
        | b"convertToCapped" => l.write(Some(c)),
        b"bulkWrite" => l.writes = spaces(m).into_iter().map(|s| s.to_lowercase()).collect(),
        b"renameCollection" => {
            let all = [Some(c), m.get("to")].into_iter().map(|e| e.and_then(|e| e.str()).unwrap_or("").to_lowercase());
            l.writes = all.collect();
        }
        k if HARMLESS.iter().any(|h| h.as_bytes() == k) => kind = Kind::Other,
        _ => l.unknown = true,
    }
    if select {
        let level = m.get("readConcern").and_then(|r| get(r.doc()?, "level")).and_then(|x| x.str());
        let odd = ["tailable", "awaitData", "$_requestReshardingResumeToken", "encryptionInformation", "explain"];
        if odd.iter().any(|k| m.get(k).is_some_and(|e| e.yes() || e.doc().is_some()))
            || matches!(level, Some("linearizable" | "snapshot"))
            || m.old.is_some()
            || !m.lists.is_empty()
        {
            l.block = Some(Block::NotSelect);
        }
        l.changing(&m.body, 0);
        if !l.writes.is_empty() {
            (kind, l.reads) = (Kind::Write, vec![]);
        }
    }
    if kind != Kind::Select {
        l.block = Some(Block::NotSelect);
        l.unknown |= l.writes.iter().any(|w| w.is_empty() || w == "?");
        l.reads = std::mem::take(&mut l.writes);
        l.reads.retain(|w| !w.is_empty() && w != "?");
    }
    let mut tables = l.reads;
    let mut seen = std::collections::HashSet::new();
    tables.retain(|t| seen.insert(t.clone()));
    Shape {
        kind,
        tables,
        tables_unknown: l.unknown,
        block: l.block,
        functions: vec![],
        nondeterministic: l.nondeterministic,
        pinned: kind == Kind::Select && !documents(&m.body).is_empty(),
        keeps: false,
    }
}

/// `comment: "sqlcache: ttl=30s"`, or `comment: {sqlcache: "ttl=30s"}` for those who have something else in it, too.
pub fn directive(m: &Msg) -> Option<Directive> {
    let c = m.get("comment")?;
    match c.doc() {
        Some(d) => parse_directive(&format!("sqlcache:{}", get(d, "sqlcache")?.str()?)),
        None => parse_directive(c.str()?),
    }
}

/// A filter means the same with its conditions in another order. But not so for a document as a value.
fn filter(d: &[u8], h: &mut blake3::Hasher, depth: usize) {
    h.update(b"{");
    for e in sorted(d) {
        h.update(&(e.key.len() as u32).to_le_bytes()).update(e.key);
        let operators = |d: &[u8]| elems(d).next().is_some() && elems(d).all(|e| e.key.starts_with(b"$"));
        match (e.key, e.doc(), e.array()) {
            (b"$and" | b"$or" | b"$nor", _, Some(a)) if depth < DEEP => {
                for x in elems(a) {
                    match x.doc() {
                        Some(d) => filter(d, h, depth + 1),
                        None => drop(h.update(x.raw)),
                    }
                }
            }
            (k, Some(d), _) if !k.starts_with(b"$") && operators(d) => {
                for x in sorted(d) {
                    h.update(x.raw);
                }
            }
            _ => drop(h.update(e.raw)),
        }
        h.update(b";");
    }
    h.update(b"}");
}

/// Everything that decides about the result.
pub fn canon(m: &Msg, h: &mut blake3::Hasher) {
    let find = !matches!(m.command().key, b"aggregate");
    for e in elems(&m.body).filter(|e| !ASIDE.contains(&e.key)) {
        match (e.key, e.doc(), e.array()) {
            (b"filter" | b"query", Some(d), _) if find => filter(d, h, 0),
            (b"pipeline", _, Some(p)) if !find => {
                for stage in elems(p) {
                    match stage.doc().and_then(|d| elems(d).next()).filter(|e| e.key == b"$match").and_then(|e| e.doc())
                    {
                        Some(d) => filter(d, h, 0),
                        None => drop(h.update(stage.raw)),
                    }
                }
            }
            _ => drop(h.update(e.raw)),
        }
    }
    for e in m.get("readConcern").and_then(|r| r.doc()).iter().flat_map(|d| elems(d)) {
        if e.key != b"afterClusterTime" {
            h.update(b"readConcern");
            h.update(e.raw);
        }
    }
}

/// Does this read preference want the primary?
pub fn primary(p: &Elem) -> bool {
    p.doc().is_some_and(|d| get(d, "mode").is_some_and(|m| m.str() == Some("primary")))
}

/// The command as it can be repeated at any time.
pub fn plain(m: &Msg) -> Vec<u8> {
    let b = elems(&m.body).filter(|e| !ASIDE.contains(&e.key)).fold(super::bson::Build::default(), |b, e| b.raw(e.raw));
    let b = match m.get("$readPreference").filter(|p| !primary(p)) {
        Some(p) => b.raw(p.raw),
        None => b,
    };
    let level = m.get("readConcern").and_then(|r| get(r.doc()?, "level"));
    match level {
        Some(l) => b.doc("readConcern", &super::bson::Build::default().raw(l.raw).end()),
        None => b,
    }
    .end()
}

#[cfg(test)]
mod tests {
    use super::super::bson::Build;
    use super::*;
    use serde_json::Value;

    fn bson(v: &Value) -> Vec<u8> {
        let put = |b: Build, k: &str, v: &Value| match v {
            Value::String(s) => b.str(k, s),
            Value::Bool(x) => b.bool(k, *x),
            Value::Number(n) => b.int(k, n.as_i64().unwrap() as i32),
            Value::Object(_) => b.doc(k, &bson(v)),
            Value::Array(_) => {
                let d = bson(v);
                let raw = [&[ARRAY], k.as_bytes(), b"\0", &d].concat();
                b.raw(&raw)
            }
            Value::Null => b,
        };
        match v {
            Value::Object(m) => m.iter().fold(Build::default(), |b, (k, v)| put(b, k, v)),
            Value::Array(a) => a.iter().enumerate().fold(Build::default(), |b, (i, v)| put(b, &i.to_string(), v)),
            _ => unreachable!(),
        }
        .end()
    }
    /// The name of the command comes first, whatever the order of the map.
    fn cmd(name: &str, coll: &str, more: Value) -> Msg {
        let more = bson(&more);
        let b = Build::default().str(name, coll);
        let b = elems(&more).fold(b, |b, e| b.raw(e.raw)).str("$db", "shop").end();
        Msg { body: b.into(), ..Default::default() }
    }
    fn j(s: &str) -> Value {
        serde_json::from_str(s).unwrap()
    }

    #[test]
    fn patterns() {
        let find = |s: &str| text(&cmd("find", "items", j(s)));
        assert_eq!(
            find(r#"{"filter": {"a": 5, "b": {"$in": [1, 2, 3]}}, "sort": {"n": -1}, "limit": 10}"#),
            "shop.items.find({a: ?, b: {$in: [?]}}).sort({n: -1}).limit(?)"
        );
        assert_eq!(find(r#"{"filter": {"a": "$5"}}"#), "shop.items.find({a: ?})");
        assert_eq!(
            find(r#"{"filter": {"$or": [{"a": 1}, {"a": 2}, {"b": 1}]}, "comment": "x", "maxTimeMS": 5, "lsid": {}}"#),
            "shop.items.find({$or: [{a: ?}, {b: ?}]})"
        );
        assert_eq!(
            find(r#"{"projection": {"a.b": 1}, "let": {"x": 1}}"#),
            r#"shop.items.find({}).project({"a.b": 1}).let({x: ?})"#
        );
        let p = r#"{"pipeline": [{"$match": {"c": 7}}, {"$lookup": {"from": "Parts", "as": "p", "pipeline": [{"$limit": 3}]}},
            {"$group": {"_id": "$c", "n": {"$sum": 1}}}, {"$sort": {"n": -1}}], "cursor": {}}"#;
        let m = cmd("aggregate", "items", j(p));
        assert!(text(&m).starts_with("shop.items.aggregate([{$match: {c: ?}}, {$lookup: {"), "{}", text(&m));
        assert!(text(&m).contains(r#"{$group: {_id: "$c", n: {$sum: ?}}}, {$sort: {n: -1}}])"#), "{}", text(&m));
        let s = shape(&m);
        assert_eq!((s.kind, s.tables, s.block), (Kind::Select, vec!["shop.items".into(), "shop.parts".into()], None));
        assert_eq!(text(&cmd("insert", "items", j("{}"))), "shop.items.insert()");
        let m = cmd("update", "items", j(r#"{"updates": [{"q": {"_id": 1}, "u": {"$set": {"a": 1}}}]}"#));
        assert_eq!(text(&m), "shop.items.update({_id: ?}, {$set: {a: ?}})");
    }

    #[test]
    fn what_it_does() {
        let agg = |p: &str| shape(&cmd("aggregate", "a", j(&format!(r#"{{"pipeline": {p}}}"#))));
        let s = agg(r#"[{"$match": {}}, {"$out": "B"}]"#);
        assert_eq!((s.kind, s.tables), (Kind::Write, vec!["shop.b".into()]));
        let s = agg(r#"[{"$merge": {"into": {"db": "x", "coll": "y"}}}]"#);
        assert_eq!((s.kind, s.tables), (Kind::Write, vec!["x.y".into()]));
        let s = agg(r#"[{"$facet": {"one": [{"$unionWith": "b"}], "two": [{"$unionWith": {"coll": "c"}}]}}]"#);
        assert_eq!(s.tables, ["shop.a", "shop.b", "shop.c"]);
        assert!(agg(r#"[{"$sample": {"size": 1}}]"#).nondeterministic);
        assert!(agg(r#"[{"$match": {"$expr": {"$lt": ["$t", "$$NOW"]}}}]"#).nondeterministic);
        assert_eq!(agg(r#"[{"$changeStream": {}}]"#).block, Some(Block::NotSelect));
        let of = |n: &str, more: &str| shape(&cmd(n, "a", j(more)));
        assert_eq!(of("find", r#"{"tailable": true}"#).block, Some(Block::NotSelect));
        assert_eq!(of("find", r#"{"readConcern": {"level": "linearizable"}}"#).block, Some(Block::NotSelect));
        assert_eq!(of("find", r#"{"readConcern": {"level": "majority"}}"#).block, None);
        assert_eq!((of("ping", "{}").kind, of("dropDatabase", "{}").tables_unknown), (Kind::Other, true));
        assert_eq!(of("bulkWrite", r#"{"nsInfo": [{"ns": "x.Y"}, {"ns": "x.z"}]}"#).tables, ["x.y", "x.z"]);
    }

    #[test]
    fn order_of_fields() {
        // By hand: in `Value`, fields have no order.
        let i = |k: &str, n: i32| Build::default().int(k, n).end();
        let two = |a: &[u8], b: &[u8]| {
            let raw = |d: &[u8]| d[4..d.len() - 1].to_vec();
            Build::default().raw(&raw(a)).raw(&raw(b)).end()
        };
        let d = |k: &str, v: &[u8]| Build::default().doc(k, v).end();
        let a = |k: &str, v: &[u8]| {
            let list = d("0", v);
            Build::default().raw(&[&[ARRAY][..], k.as_bytes(), b"\0", &list].concat()).end()
        };
        let of = |name: &str, more: Vec<u8>| {
            let body = two(&Build::default().str(name, "a").str("$db", "d").end(), &more);
            let m = Msg { body: body.into(), ..Default::default() };
            let mut h = blake3::Hasher::new();
            canon(&m, &mut h);
            (text(&m), h.finalize())
        };
        let same = |n: &str, a: Vec<u8>, b: Vec<u8>| {
            let (x, y) = (of(n, a), of(n, b));
            (x.0 == y.0, x.1 == y.1)
        };
        let (x, y) = (i("x", 1), i("y", 2));
        let (xy, yx) = (two(&x, &y), two(&y, &x));
        assert_ne!(xy, yx);
        let (lo, hi) = (i("$gt", 1), i("$lt", 2));
        for (n, one, other) in [
            ("find", d("filter", &xy), d("filter", &yx)),
            ("find", d("filter", &d("x", &two(&lo, &hi))), d("filter", &d("x", &two(&hi, &lo)))),
            ("count", d("query", &a("$or", &xy)), d("query", &a("$or", &yx))),
            ("aggregate", a("pipeline", &d("$match", &xy)), a("pipeline", &d("$match", &yx))),
        ] {
            assert_eq!(same(n, one, other), (true, true), "{n}");
        }
        // A document as a value is something else then, and so is a sort order. Fields of a result are in this order.
        for (n, one, other, pattern) in [
            ("find", d("filter", &d("x", &xy)), d("filter", &d("x", &yx)), true),
            ("find", d("filter", &xy), d("filter", &two(&i("x", 2), &i("y", 1))), true),
            ("find", d("sort", &xy), d("sort", &yx), false),
            ("aggregate", a("pipeline", &d("$sort", &xy)), a("pipeline", &d("$sort", &yx)), false),
            ("aggregate", a("pipeline", &d("$group", &xy)), a("pipeline", &d("$group", &yx)), true),
        ] {
            assert_eq!(same(n, one, other), (pattern, false), "{n}");
        }
    }

    #[test]
    fn single_documents() {
        let of = |n: &str, more: &str| documents(&cmd(n, "a", j(more)).body);
        let one = of("find", r#"{"filter": {"_id": 5, "x": 1}}"#);
        assert_eq!(one.len(), 1);
        assert_eq!(of("find", r#"{"filter": {"_id": {"$eq": 5}}}"#), one);
        assert_eq!(of("count", r#"{"query": {"_id": {"$in": [5]}}}"#), one);
        assert_eq!(of("aggregate", r#"{"pipeline": [{"$match": {"_id": 5}}, {"$project": {"a": 1}}]}"#), one);
        for (n, q) in [
            ("find", r#"{"filter": {"x": 5}}"#),
            ("find", r#"{"filter": {"_id": {"$gt": 5}}}"#),
            ("find", r#"{"filter": {"_id": {"$in": [5], "$gt": 1}}}"#),
            ("find", r#"{"filter": {"_id": 5}, "collation": {"locale": "en"}}"#),
            ("aggregate", r#"{"pipeline": [{"$match": {"_id": 5}}, {"$unionWith": "a"}]}"#),
            ("aggregate", r#"{"pipeline": [{"$project": {"_id": "$x"}}, {"$match": {"_id": 5}}]}"#),
        ] {
            assert!(of(n, q).is_empty(), "{q}");
        }
        // 5, 5.0 and NumberLong(5) are the same document.
        let id = |b: Build| document(&get(&b.end(), "_id").unwrap());
        let n = id(Build::default().int("_id", 5));
        assert_eq!((id(Build::default().double("_id", 5.0)), id(Build::default().long("_id", 5))), (n, n));
        assert_ne!(id(Build::default().double("_id", 5.5)), n);
        assert_eq!(id(Build::default().double("_id", -0.0)), id(Build::default().int("_id", 0)));
        assert_ne!(id(Build::default().str("_id", "5")), n);
        assert_eq!(id(Build::default().doc("_id", &[5, 0, 0, 0, 0])), None);
    }

    #[test]
    fn keys() {
        let key = |s: &str| {
            let mut h = blake3::Hasher::new();
            canon(&cmd("find", "items", j(s)), &mut h);
            h.finalize()
        };
        let a = key(r#"{"filter": {"a": 1}}"#);
        assert_eq!(
            a,
            key(r#"{"filter": {"a": 1}, "comment": "x", "maxTimeMS": 9, "readConcern": {"afterClusterTime": 5}}"#)
        );
        assert_ne!(a, key(r#"{"filter": {"a": 2}}"#));
        assert_ne!(a, key(r#"{"filter": {"a": 1}, "batchSize": 5}"#));
        assert_ne!(a, key(r#"{"filter": {"a": 1}, "readConcern": {"level": "majority"}}"#));
        let d = |c: &str| directive(&cmd("find", "items", j(&format!(r#"{{"comment": {c}}}"#)))).and_then(|d| d.ttl_ms);
        assert_eq!(
            (d(r#""sqlcache: ttl=5s""#), d(r#"{"sqlcache": "ttl=5s"}"#), d(r#""hello""#)),
            (Some(5000), Some(5000), None)
        );
    }
}
