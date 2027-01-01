//! Reading the binary log: which tables did each transaction change?
//!
//! Of the rows, only the primary key is read, see `crate::rows`.

use crate::keys::{self, Keys, Rows};
use crate::rows::{Layout, Primary};
use crate::sql::{self, Access};
use anyhow::{Context, Result, bail, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::io::Read;
use std::sync::Arc;

/// MySQL's GTIDs: for each source, ranges of numbers [from, to).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(into = "String", try_from = "String")]
pub struct GtidSet(BTreeMap<[u8; 16], Vec<(u64, u64)>>);

impl GtidSet {
    /// None for forms we do not follow, such as GTIDs with tags.
    pub fn parse(s: &str) -> Option<Self> {
        let mut out = GtidSet::default();
        for part in s.split(',').map(str::trim).filter(|p| !p.is_empty()) {
            let mut it = part.split(':');
            let hex: String = it.next()?.chars().filter(|c| *c != '-').collect();
            let id = u128::from_str_radix(&hex, 16).ok().filter(|_| hex.len() == 32)?.to_be_bytes();
            for r in it {
                let (a, b) = r.split_once('-').unwrap_or((r, r));
                let (a, b): (u64, u64) = (a.parse().ok()?, b.parse().ok()?);
                out.add_range(id, a, b.checked_add(1)?);
            }
        }
        Some(out)
    }
    pub fn add(&mut self, id: [u8; 16], n: u64) {
        self.add_range(id, n, n + 1);
    }
    fn add_range(&mut self, id: [u8; 16], mut from: u64, mut to: u64) {
        let v = self.0.entry(id).or_default();
        // Almost always the next number.
        if let Some(l) = v.last_mut().filter(|l| l.1 == from) {
            l.1 = to;
            return;
        }
        let i = v.partition_point(|r| r.1 < from);
        let j = v.partition_point(|r| r.0 <= to);
        if i < j {
            from = from.min(v[i].0);
            to = to.max(v[j - 1].1);
        }
        v.splice(i..j, [(from, to)]);
    }
    pub fn merge(&mut self, o: &GtidSet) {
        o.0.iter().for_each(|(id, v)| v.iter().for_each(|r| self.add_range(*id, r.0, r.1)));
    }
    pub fn contains(&self, o: &GtidSet) -> bool {
        o.0.iter().all(|(id, v)| {
            let mine = self.0.get(id).map_or(&[][..], |v| v);
            v.iter().all(|r| mine.iter().any(|m| m.0 <= r.0 && r.1 <= m.1))
        })
    }
    pub fn is_empty(&self) -> bool {
        self.0.is_empty()
    }
    fn encode(&self) -> Vec<u8> {
        let mut b = (self.0.len() as u64).to_le_bytes().to_vec();
        for (id, v) in &self.0 {
            b.extend_from_slice(id);
            b.extend_from_slice(&(v.len() as u64).to_le_bytes());
            v.iter().flat_map(|r| [r.0, r.1]).for_each(|n| b.extend_from_slice(&n.to_le_bytes()));
        }
        b
    }
}
impl fmt::Display for GtidSet {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        for (i, (id, v)) in self.0.iter().enumerate() {
            let h = format!("{:032x}", u128::from_be_bytes(*id));
            let sep = if i > 0 { "," } else { "" };
            write!(f, "{sep}{}-{}-{}-{}-{}", &h[..8], &h[8..12], &h[12..16], &h[16..20], &h[20..])?;
            for &(a, b) in v {
                if b == a + 1 { write!(f, ":{a}")? } else { write!(f, ":{a}-{}", b - 1)? }
            }
        }
        Ok(())
    }
}
impl From<GtidSet> for String {
    fn from(g: GtidSet) -> String {
        g.to_string()
    }
}
impl TryFrom<String> for GtidSet {
    type Error = &'static str;
    fn try_from(s: String) -> Result<Self, Self::Error> {
        GtidSet::parse(&s).ok_or("bad GTID set")
    }
}

/// How far the log has been read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Position {
    Gtids(GtidSet),
    /// MariaDB: the last transaction of each domain, as (server id, number).
    Domains(BTreeMap<u32, (u32, u64)>),
    /// Without GTIDs. Means something on one server only.
    File(String, u64),
}

impl Position {
    /// MariaDB: 0-1-100,1-2-50
    pub fn domains(s: &str) -> Option<Self> {
        let one = |p: &str| {
            let mut n = p.trim().split('-').map(|x| x.parse::<u64>().ok());
            Some((n.next()?? as u32, (n.next()?? as u32, n.next()??)))
        };
        s.split(',').filter(|p| !p.trim().is_empty()).map(one).collect::<Option<_>>().map(Position::Domains)
    }
    /// Has everything up to `o` been read?
    pub fn reached(&self, o: &Position) -> bool {
        // binlog.999999 is followed by binlog.1000000
        let file = |f: &str| f.rsplit_once('.').map_or(0, |x| x.1.parse::<u64>().unwrap_or(0));
        match (self, o) {
            (Position::Gtids(a), Position::Gtids(b)) => a.contains(b),
            (Position::Domains(a), Position::Domains(b)) => b.iter().all(|(d, x)| a.get(d).is_some_and(|m| m.1 >= x.1)),
            (Position::File(f, p), Position::File(g, q)) => (file(f), p) >= (file(g), q),
            _ => false,
        }
    }
    /// The command that asks the server for everything after this position.
    pub fn dump(&self, server_id: u32) -> Vec<u8> {
        let (name, pos) = if let Position::File(f, p) = self { (f.as_str(), *p) } else { ("", 4) };
        let mut b = vec![];
        if let Position::Gtids(g) = self {
            b.extend_from_slice(&[0x1e, 4, 0]);
            b.extend_from_slice(&server_id.to_le_bytes());
            b.extend_from_slice(&0u32.to_le_bytes());
            b.extend_from_slice(&pos.to_le_bytes());
            let set = g.encode();
            b.extend_from_slice(&(set.len() as u32).to_le_bytes());
            b.extend_from_slice(&set);
        } else {
            b.push(0x12);
            b.extend_from_slice(&(pos as u32).to_le_bytes());
            b.extend_from_slice(&[0, 0]);
            b.extend_from_slice(&server_id.to_le_bytes());
            b.extend_from_slice(name.as_bytes());
        }
        b
    }
}
impl fmt::Display for Position {
    fn fmt(&self, f: &mut fmt::Formatter) -> fmt::Result {
        match self {
            Position::Gtids(g) => g.fmt(f),
            Position::Domains(m) => {
                f.write_str(&m.iter().map(|(d, (s, n))| format!("{d}-{s}-{n}")).collect::<Vec<_>>().join(","))
            }
            Position::File(n, p) => write!(f, "{n}:{p}"),
        }
    }
}

/// What changed.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Changed {
    /// `db.table` in lower case. True if rows were updated or deleted, which can reach other tables through
    /// foreign keys.
    pub tables: BTreeMap<String, bool>,
    /// Tables of which only these rows have changed.
    pub rows: Rows,
    /// Could be anything.
    pub all: bool,
    /// Tables or views were defined anew.
    pub ddl: bool,
    /// Users and roles that may have lost privileges.
    pub users: BTreeSet<String>,
    /// Privileges or members of roles have changed in some way.
    pub access: bool,
}
impl Changed {
    pub fn is_empty(&self) -> bool {
        self.tables.is_empty() && !self.all && !self.ddl && !self.access
    }
    /// `more`: see `tables`. `rows`: the rows that changed, None = could be any.
    pub fn add(&mut self, table: &str, more: bool, rows: Option<Keys>) {
        let first = match self.tables.get_mut(table) {
            Some(x) => {
                *x |= more;
                false
            }
            None => self.tables.insert(table.into(), more).is_none(),
        };
        keys::merge(&mut self.rows, table, first, rows);
    }
    /// Is it known that any row of this table may have changed?
    fn whole(&self, table: &str) -> bool {
        self.tables.contains_key(table) && !self.rows.contains_key(table)
    }
    pub fn merge(&mut self, mut o: Changed) {
        for (t, x) in o.tables {
            let rows = o.rows.remove(&t);
            self.add(&t, x, rows);
        }
        self.all |= o.all;
        self.ddl |= o.ddl;
        self.users.extend(o.users);
        self.access |= o.access;
    }
}

/// Complete transactions since somebody last looked.
#[derive(Clone, Debug, Default)]
pub struct Batch {
    pub changed: Changed,
    pub transactions: u64,
    /// MySQL: those that changed something. They can be in the log before others can see the change.
    pub gtids: GtidSet,
    /// Where the last one ends, as file and position.
    pub end: Option<Position>,
    pub bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Gtid {
    None,
    My([u8; 16], u64),
    Maria(u32, u32, u64),
}

pub struct Reader {
    pub pos: Position,
    file: String,
    at: u64,
    /// Events end with a checksum.
    checksums: bool,
    /// Table numbers in row events.
    names: HashMap<u64, Arc<Table>>,
    /// The primary keys of tables, by database and name. None = not known or not supported.
    pub keys: HashMap<(String, String), Option<Arc<Primary>>>,
    /// Tables whose keys are wanted.
    pub wanted: BTreeSet<(String, String)>,
    /// How often definitions have changed. `keys` are forgotten then.
    pub definitions: u64,
    trx: Changed,
    gtid: Gtid,
    in_trx: bool,
    /// Transactions that wait for XA COMMIT.
    prepared: HashMap<String, Changed>,
    /// The privilege tables were changed directly.
    privileges: bool,
}

/// A table as the log announces it before its rows.
struct Table {
    /// In lower case.
    name: String,
    full: (String, String),
    layout: Option<Layout>,
}

/// Row events in compressed transactions that are longer are not taken apart.
const LONG: u64 = 1 << 20;
/// So many tables may wait for somebody to look at their keys.
const WANTED: usize = 1_000;

/// Only for the few events that need it.
fn crc32(b: &[u8]) -> u32 {
    !b.iter().fold(!0, |c, x| (0..8).fold(c ^ *x as u32, |c, _| if c & 1 == 1 { c >> 1 ^ 0xedb8_8320 } else { c >> 1 }))
}

fn le(b: &[u8], at: usize, n: usize) -> Result<u64> {
    let b = b.get(at..at + n).context("short event")?;
    Ok(b.iter().rev().fold(0, |v, x| v << 8 | *x as u64))
}

/// System tables that say who may do what, of MySQL and MariaDB.
const PRIVILEGES: [&str; 11] = [
    "user",
    "db",
    "tables_priv",
    "columns_priv",
    "procs_priv",
    "proxies_priv",
    "global_grants",
    "role_edges",
    "default_roles",
    "roles_mapping",
    "global_priv",
];
const SYSTEM: [&str; 4] = ["mysql.", "sys.", "performance_schema.", "information_schema."];

impl Reader {
    pub fn new(pos: Position) -> Self {
        let (file, at) = if let Position::File(f, p) = &pos { (f.clone(), *p) } else { Default::default() };
        Reader {
            pos,
            file,
            at,
            checksums: false,
            names: HashMap::new(),
            keys: HashMap::new(),
            wanted: BTreeSet::new(),
            definitions: 0,
            trx: Changed::default(),
            gtid: Gtid::None,
            in_trx: false,
            prepared: HashMap::new(),
            privileges: false,
        }
    }

    /// One event as it comes from the server.
    pub fn read(&mut self, e: &[u8], out: &mut Batch) -> Result<()> {
        ensure!(e.len() >= 23, "short event");
        let (body, sum) = e.split_at(e.len() - 4);
        let good = || crc32(body) == u32::from_le_bytes([sum[0], sum[1], sum[2], sum[3]]);
        let strip = match e[4] {
            // Says whether the events after it have one.
            15 => {
                self.checksums = body.last() == Some(&1) && good();
                self.checksums
            }
            // Those that the server makes up for us may have none.
            4 | 27 | 41 => good(),
            _ => self.checksums,
        };
        self.event(if strip { body } else { e }, out)
    }

    /// One event, with its header, without a checksum.
    fn event(&mut self, e: &[u8], out: &mut Batch) -> Result<()> {
        ensure!(e.len() >= 19, "short event");
        let (kind, server, at, b) = (e[4], le(e, 5, 4)? as u32, le(e, 13, 4)?, &e[19..]);
        out.bytes += e.len() as u64;
        match kind {
            2 => {
                let (db, status) = (le(b, 8, 1)? as usize, le(b, 11, 2)? as usize);
                let from = 13 + status;
                let name = b.get(from..from + db).context("short event")?;
                let q = b.get(from + db + 1..).context("short event")?;
                self.statement(&String::from_utf8_lossy(name), q, at, out);
            }
            // The next file.
            4 => {
                self.file = String::from_utf8_lossy(b.get(8..).context("short event")?).into_owned();
                self.at = le(b, 0, 8)?;
                if let Position::File(f, p) = &mut self.pos {
                    (*f, *p) = (self.file.clone(), self.at);
                }
            }
            16 => self.end(at, out),
            // Rows of one table follow.
            19 => {
                let id = le(b, 0, 6)?;
                let n = le(b, 8, 1)? as usize;
                let db = b.get(9..9 + n).context("short event")?;
                let m = le(b, 10 + n, 1)? as usize;
                let t = b.get(11 + n..11 + n + m).context("short event")?;
                let full = (String::from_utf8_lossy(db).into_owned(), String::from_utf8_lossy(t).into_owned());
                let name = format!("{}.{}", full.0, full.1).to_lowercase();
                let layout = b.get(12 + n + m..).and_then(Layout::read);
                self.names.insert(id, Arc::new(Table { name, full, layout }));
            }
            // Rows, also in MariaDB's compressed form: the number of the table is not compressed.
            23..=25 | 30..=32 | 39 | 166..=171 => {
                let id = le(b, 0, 6)?;
                let insert = matches!(kind, 23 | 30 | 166 | 169);
                match self.names.get(&id).cloned() {
                    // System tables also change through GRANT and the like.
                    Some(t) if SYSTEM.iter().any(|s| t.name.starts_with(s)) => {
                        self.privileges |= PRIVILEGES.contains(&t.name.trim_start_matches("mysql."));
                    }
                    Some(t) => {
                        // After many changes, or if any row may have changed already, the rows do not matter.
                        let known = self.trx.whole(&t.name) || out.changed.whole(&t.name);
                        let rows = if known { None } else { self.rows(kind, b, &t) };
                        self.trx.add(&t.name, !insert, rows);
                    }
                    None => self.trx.all = true,
                }
            }
            // Something is missing in the log.
            26 => self.trx.all = true,
            // Nothing new. Tells the position, which also moves without transactions.
            27 if self.trx.is_empty() && !self.in_trx && self.gtid == Gtid::None => {
                self.file = String::from_utf8_lossy(b).into_owned();
                if let Position::File(f, p) = &mut self.pos {
                    if f != &self.file || *p < at {
                        self.at = at;
                        (*f, *p) = (self.file.clone(), at);
                    }
                }
            }
            33 => {
                self.next(at, out);
                self.gtid = Gtid::My(b.get(1..17).context("short event")?.try_into()?, le(b, 17, 8)?);
            }
            34 => self.next(at, out),
            // XA PREPARE
            38 => {
                let (one_phase, format) = (le(b, 0, 1)? == 1, le(b, 1, 4)? as i32);
                let (n, m) = (le(b, 5, 4)? as usize, le(b, 9, 4)? as usize);
                let hex = |x: &[u8]| x.iter().map(|c| format!("{c:02x}")).collect::<String>();
                let data = b.get(13..13 + n + m).context("short event")?;
                if !one_phase {
                    let id = format!("x'{}',x'{}',{format}", hex(&data[..n]), hex(&data[n..]));
                    let t = std::mem::take(&mut self.trx);
                    if self.prepared.len() < 10_000 {
                        self.prepared.insert(id, t);
                    }
                }
                self.end(at, out);
            }
            // A transaction compressed by MySQL.
            40 => {
                let mut rest = b;
                let mut zstd = true;
                loop {
                    let what = crate::mysql::wire::get_lenenc(&mut rest).context("short event")?;
                    if what == 0 {
                        break;
                    }
                    let n = crate::mysql::wire::get_lenenc(&mut rest).context("short event")? as usize;
                    let v = rest.get(..n).context("short event")?;
                    if what == 2 {
                        zstd = v == [0];
                    }
                    rest = &rest[n..];
                }
                if zstd {
                    self.inner(zstd::stream::read::Decoder::with_buffer(rest)?, at, out)?;
                } else {
                    self.inner(rest, at, out)?;
                }
            }
            // A GTID with a tag: without them, positions in files still work.
            42 if matches!(self.pos, Position::Gtids(_)) => bail!("GTIDs with tags"),
            42 => self.next(at, out),
            // MariaDB: GTID. Takes the place of BEGIN, except for a statement that stands alone.
            162 => {
                self.next(at, out);
                self.gtid = Gtid::Maria(le(b, 8, 4)? as u32, server, le(b, 0, 8)?);
                self.in_trx = b.get(12).context("short event")? & 1 == 0;
            }
            // MariaDB: a compressed statement.
            165 => {
                self.trx.all = true;
                self.defined();
                if !self.in_trx {
                    self.end(at, out);
                }
            }
            _ => {}
        }
        Ok(())
    }

    /// Which rows an event has changed. None = could be any of the table.
    fn rows(&mut self, kind: u8, b: &[u8], t: &Table) -> Option<Keys> {
        let layout = t.layout.as_ref()?;
        let Some(key) = self.keys.get(&t.full) else {
            if self.wanted.len() < WANTED {
                self.wanted.insert(t.full.clone());
            }
            return None;
        };
        let key = key.as_ref()?;
        let mut k = Keys { desc: key.desc.clone(), ..Default::default() };
        crate::rows::changed(kind, b, layout, key, &mut k.set)?;
        Some(k)
    }
    /// Tables may look different from now on.
    fn defined(&mut self) {
        self.trx.ddl = true;
        self.definitions += 1;
        self.keys.clear();
    }

    /// The events of a compressed transaction. Together they can be much larger than memory.
    fn inner(&mut self, mut r: impl Read, at: u64, out: &mut Batch) -> Result<()> {
        loop {
            let mut one = vec![];
            if r.by_ref().take(19).read_to_end(&mut one)? == 0 {
                return Ok(());
            }
            let n = le(&one, 9, 4)?;
            ensure!(n >= 19 && one[4] != 40, "bad event");
            // Of many rows, the beginning is enough.
            let rows = matches!(one[4], 23..=25 | 30..=32 | 39);
            let keep = if rows && n > LONG { 64 } else { n } - 19;
            let got = r.by_ref().take(keep).read_to_end(&mut one)? as u64;
            let rest = n - 19 - keep;
            ensure!(
                got == keep && std::io::copy(&mut r.by_ref().take(rest), &mut std::io::sink())? == rest,
                "short event"
            );
            // Inside, positions are not those of the file.
            one[13..17].copy_from_slice(&(at as u32).to_le_bytes());
            self.event(&one, out)?;
        }
    }

    fn statement(&mut self, db: &str, q: &[u8], at: u64, out: &mut Batch) {
        let head = String::from_utf8_lossy(&q[..q.len().min(400)]).trim().to_lowercase();
        let is = |s: &str| head == s || head.starts_with(s) && head[s.len()..].starts_with([' ', '`']);
        if is("begin") || is("xa start") {
            self.in_trx = true;
        } else if is("commit") || head == "rollback" {
            self.end(at, out);
        } else if is("savepoint") || is("release") || is("rollback") || is("xa end") {
        } else if is("xa commit") || is("xa rollback") {
            let id = head.splitn(3, ' ').nth(2).unwrap_or("").replace(' ', "");
            let was = self.prepared.remove(id.trim_end_matches("onephase"));
            if is("xa commit") && !head.contains("one phase") {
                self.trx.merge(was.unwrap_or(Changed { all: true, ..Default::default() }));
            }
            self.end(at, out);
        } else {
            match sql::access(q) {
                Access::Same => {}
                Access::More => self.trx.access = true,
                Access::Less(v) => {
                    self.trx.access = true;
                    self.trx.users.extend(v);
                }
                Access::Reload if !std::mem::take(&mut self.privileges) => {}
                Access::Unclear | Access::Reload => (self.trx.all, self.trx.access) = (true, true),
            }
            match sql::changed_tables(q, db) {
                Some(v) => {
                    if !v.is_empty() {
                        self.defined();
                    }
                    v.iter().for_each(|t| self.trx.add(t, true, None));
                }
                None => {
                    self.trx.all = true;
                    self.defined();
                }
            }
            if !self.in_trx {
                self.end(at, out);
            }
        }
    }

    /// Another transaction begins, so the last one has ended, however it did.
    fn next(&mut self, at: u64, out: &mut Batch) {
        if self.gtid != Gtid::None || !self.trx.is_empty() {
            self.end(at, out);
        }
    }

    fn end(&mut self, at: u64, out: &mut Batch) {
        let t = std::mem::take(&mut self.trx);
        self.in_trx = false;
        self.names.clear();
        out.transactions += 1;
        match (std::mem::replace(&mut self.gtid, Gtid::None), &mut self.pos) {
            (Gtid::My(id, n), Position::Gtids(g)) => {
                g.add(id, n);
                if !t.is_empty() {
                    out.gtids.add(id, n);
                }
            }
            (Gtid::Maria(d, s, n), Position::Domains(m)) => drop(m.insert(d, (s, n))),
            _ => {}
        }
        // The log has only 32 bits for it.
        let low = self.at & 0xffff_ffff;
        self.at = (self.at & !0xffff_ffff) + at + if at < low { 1 << 32 } else { 0 };
        let end = Position::File(self.file.clone(), self.at);
        if let Position::File(..) = self.pos {
            self.pos = end.clone();
        }
        out.end = Some(end);
        out.changed.merge(t);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    const U: &str = "58922003-0455-11f2-869e-8695369fccc8";

    #[test]
    fn gtid_sets() {
        let g = |s: &str| GtidSet::parse(s).unwrap();
        let mut a = g(&format!("{U}:1-5:7:9-12"));
        assert_eq!(a.to_string(), format!("{U}:1-5:7:9-12"));
        let id = *a.0.keys().next().unwrap();
        a.add(id, 13);
        a.add(id, 6);
        assert_eq!(a.to_string(), format!("{U}:1-7:9-13"));
        a.add(id, 8);
        a.add(id, 3);
        assert_eq!(a.to_string(), format!("{U}:1-13"));
        assert!(a.contains(&g(&format!("{U}:2-4:13"))) && a.contains(&g("")));
        assert!(!a.contains(&g(&format!("{U}:13-14"))) && !g("").contains(&a));
        a.merge(&g(&format!("{U}:20,00000000-0000-0000-0000-000000000001:1")));
        assert_eq!(a.to_string(), format!("00000000-0000-0000-0000-000000000001:1,{U}:1-13:20"));
        assert_eq!(serde_json::from_str::<GtidSet>(&serde_json::to_string(&a).unwrap()).unwrap(), a);
        assert!(GtidSet::parse(&format!("{U}:tag:1-5")).is_none() && GtidSet::parse("x:1").is_none());
        // One source with one range.
        assert_eq!(g(&format!("{U}:1-5")).encode().len(), 8 + 16 + 8 + 16);
    }

    #[test]
    fn positions() {
        let d = |s: &str| Position::domains(s).unwrap();
        assert!(d("0-1-100,1-2-5").reached(&d("0-3-99")) && !d("0-1-100").reached(&d("0-1-100,1-2-5")));
        assert_eq!(d("0-1-100,1-2-5").to_string(), "0-1-100,1-2-5");
        assert!(d("").reached(&d("")) && Position::domains("0-1").is_none());
        let f = |n: &str, p| Position::File(n.into(), p);
        assert!(f("b.1000000", 4).reached(&f("b.999999", 900)) && !f("b.000001", 4).reached(&f("b.000001", 5)));
    }

    fn ev(kind: u8, at: u32, body: &[u8]) -> Vec<u8> {
        let mut e = vec![0, 0, 0, 0, kind, 1, 0, 0, 0];
        e.extend_from_slice(&(19 + body.len() as u32).to_le_bytes());
        e.extend_from_slice(&at.to_le_bytes());
        e.extend_from_slice(&[0, 0]);
        e.extend_from_slice(body);
        e
    }
    fn query(q: &str) -> Vec<u8> {
        [&[0; 8][..], &[2, 0, 0, 0, 0], b"Db\0", q.as_bytes()].concat()
    }
    fn map(id: u8, db: &str, t: &str) -> Vec<u8> {
        let mut b = vec![id, 0, 0, 0, 0, 0, 1, 0, db.len() as u8];
        b.extend_from_slice(db.as_bytes());
        b.extend_from_slice(&[0, t.len() as u8]);
        b.extend_from_slice(t.as_bytes());
        b.push(0);
        b
    }
    fn run(r: &mut Reader, ev: &[Vec<u8>]) -> Batch {
        let mut b = Batch::default();
        ev.iter().for_each(|e| r.event(e, &mut b).unwrap());
        b
    }
    fn list(b: &Batch) -> String {
        b.changed.tables.iter().map(|(t, x)| format!("{t}{}", if *x { "!" } else { "" })).collect::<Vec<_>>().join(" ")
    }
    fn gtid(n: u8) -> Vec<u8> {
        ev(33, 0, &[&[0][..], &[7; 16], &[n, 0, 0, 0, 0, 0, 0, 0]].concat())
    }

    #[test]
    fn transactions_count_when_complete() {
        let mut r = Reader::new(Position::Gtids(Default::default()));
        let rows = |kind, id| ev(kind, 0, &[id, 0, 0, 0, 0, 0, 0, 0]);
        let b = run(
            &mut r,
            &[gtid(1), ev(2, 0, &query("BEGIN")), ev(19, 0, &map(5, "Db", "T")), ev(19, 0, &map(6, "mysql", "user"))],
        );
        assert!(b.changed.is_empty() && b.transactions == 0);
        let b = run(&mut r, &[rows(30, 5), rows(32, 6), ev(16, 0, &[0; 8])]);
        assert_eq!((list(&b).as_str(), b.transactions, b.changed.all), ("db.t", 1, false));
        assert!(b.gtids.to_string().ends_with(":1") && r.pos.to_string().ends_with(":1"));
        // A statement by itself, and an empty transaction.
        let b = run(&mut r, &[gtid(2), ev(2, 0, &query("drop table if exists x, `o`.`Y` /* generated by server */"))]);
        assert_eq!((list(&b).as_str(), b.changed.ddl), ("db.x! o.y!", true));
        let b = run(&mut r, &[gtid(3), ev(2, 0, &query("BEGIN")), ev(2, 0, &query("COMMIT"))]);
        assert!(b.changed.is_empty() && b.gtids.is_empty() && r.pos.to_string().ends_with(":1-3"));
        // Rows of a table that was not announced.
        let b = run(&mut r, &[gtid(4), ev(2, 0, &query("BEGIN")), rows(31, 9), ev(16, 0, &[0; 8])]);
        assert!(b.changed.all);
        assert!(r.event(&ev(42, 0, &[]), &mut Batch::default()).is_err());
        assert!(r.event(&ev(33, 0, &[1]), &mut Batch::default()).is_err());
    }

    #[test]
    fn rows_by_key() {
        // (int, int), with the key in the first column.
        let map = |id: u8| [&map(id, "D", "T")[..], &[2, 3, 3, 0, 0]].concat();
        let rows = |kind, id: u8, v: u8| ev(kind, 0, &[id, 0, 0, 0, 0, 0, 0, 0, 2, 0, 2, 3, 0, v, 0, 0, 0, 9, 0, 0, 0]);
        let trx = |n, v| [gtid(n), ev(2, 0, &query("BEGIN")), ev(19, 0, &map(5)), rows(30, 5, v), ev(16, 0, &[0; 8])];
        let full = ("D".to_string(), "T".to_string());
        let mut r = Reader::new(Position::Gtids(Default::default()));
        let b = run(&mut r, &trx(1, 1));
        assert!(b.changed.rows.is_empty() && r.wanted.contains(&full));
        let key = Primary { width: 2, parts: vec![(0, keys::Class::Int, false)], desc: "m;i.id".into() };
        r.keys.insert(full, Some(Arc::new(key)));
        let mut b = run(&mut r, &[trx(2, 1), trx(3, 2), trx(4, 2)].concat());
        assert_eq!((list(&b).as_str(), b.changed.rows["d.t"].set.len()), ("d.t", 2));
        // Once any row may have changed, it stays so.
        b.changed.merge(Changed { tables: [("d.t".to_string(), true)].into(), ..Default::default() });
        b.changed.merge(run(&mut r, &trx(5, 1)).changed);
        assert_eq!((list(&b).as_str(), b.changed.rows.len()), ("d.t!", 0));
        // After a change of definitions, the key may be another one.
        let b = run(&mut r, &[&[gtid(6), ev(2, 0, &query("create table x (a int)"))][..], &trx(7, 1)].concat());
        assert!(b.changed.rows.is_empty() && r.definitions == 1);
    }

    #[test]
    fn checksums() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
        let sum = |mut e: Vec<u8>| {
            e.extend_from_slice(&crc32(&e).to_le_bytes());
            e
        };
        let mut r = Reader::new(Position::File("b.000001".into(), 4));
        let rotate = ev(4, 0, &[&[4, 0, 0, 0, 0, 0, 0, 0][..], b"b.000007"].concat());
        let mut b = Batch::default();
        for e in [rotate.clone(), sum(ev(15, 0, &[9, 9, 1])), sum(ev(2, 50, &query("truncate x")))] {
            r.read(&e, &mut b).unwrap();
        }
        assert_eq!((list(&b).as_str(), r.pos.to_string().as_str()), ("db.x!", "b.000007:50"));
        let mut b = Batch::default();
        for e in [sum(rotate), ev(15, 0, &[9, 9, 0, 0, 0, 0, 0]), ev(2, 50, &query("truncate y"))] {
            r.read(&e, &mut b).unwrap();
        }
        assert_eq!((list(&b).as_str(), r.pos.to_string().as_str()), ("db.y!", "b.000007:50"));
    }

    #[test]
    fn compressed_transactions() {
        let mut r = Reader::new(Position::Gtids(Default::default()));
        let rows = [&[5, 0, 0, 0, 0, 0, 0, 0][..], &[1; 5000]].concat();
        let inner = [ev(2, 0, &query("BEGIN")), ev(19, 0, &map(5, "d", "t")), ev(31, 0, &rows), ev(16, 0, &[0; 8])];
        let inner = inner.concat();
        let zstd = zstd::bulk::compress(&inner, 1).unwrap();
        for (kind, body) in [(0u8, zstd), (255, inner)] {
            let head: &[u8] = if kind == 0 { &[2, 1, 0, 0] } else { &[2, 3, 252, 255, 0, 0] };
            let b = run(&mut r, &[gtid(1), ev(40, 0, &[head, &body].concat())]);
            assert_eq!((list(&b).as_str(), b.transactions, b.changed.all), ("d.t!", 1, false));
        }
    }

    #[test]
    fn two_phase_commit() {
        let mut r = Reader::new(Position::Gtids(Default::default()));
        let rows = ev(24, 0, &[5, 0, 0, 0, 0, 0, 0, 0]);
        let prepare = [&[0][..], &1u32.to_le_bytes(), &2u32.to_le_bytes(), &0u32.to_le_bytes(), b"ab"].concat();
        let b = run(
            &mut r,
            &[
                gtid(1),
                ev(2, 0, &query("XA START X'6162',X'',1")),
                ev(19, 0, &map(5, "d", "t")),
                rows,
                ev(2, 0, &query("XA END X'6162',X'',1")),
                ev(38, 0, &prepare),
            ],
        );
        assert!(b.changed.is_empty() && b.transactions == 1);
        let b = run(&mut r, &[gtid(2), ev(2, 0, &query("XA COMMIT X'6162',X'',1"))]);
        assert_eq!((list(&b).as_str(), b.changed.all), ("d.t!", false));
        // Prepared before we began to read.
        let b = run(&mut r, &[gtid(3), ev(2, 0, &query("XA COMMIT X'63',X'',1"))]);
        assert!(b.changed.all);
    }

    #[test]
    fn files() {
        let mut r = Reader::new(Position::File("b.000001".into(), 4));
        run(&mut r, &[ev(2, 700, &query("create table x (a int)"))]);
        assert_eq!(r.pos.to_string(), "b.000001:700");
        run(&mut r, &[ev(4, 0, &[&[4, 0, 0, 0, 0, 0, 0, 0][..], b"b.000002"].concat())]);
        assert_eq!(r.pos.to_string(), "b.000002:4");
        run(&mut r, &[ev(2, 4_000_000_000, &query("truncate x")), ev(2, 5, &query("truncate x"))]);
        assert_eq!(r.pos, Position::File("b.000002".into(), (1 << 32) + 5));
    }

    #[test]
    fn mariadb() {
        let mut r = Reader::new(Position::domains("0-1-7").unwrap());
        let gtid = |n: u8, alone| ev(162, 0, &[n, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, alone]);
        let b = run(&mut r, &[gtid(8, 0), ev(19, 0, &map(5, "d", "t")), ev(166, 0, &[5, 0, 0, 0, 0, 0])]);
        assert_eq!((b.transactions, r.pos.to_string().as_str()), (0, "0-1-7"));
        let b = run(&mut r, &[ev(16, 0, &[0; 8]), gtid(9, 1), ev(2, 0, &query("alter table t add b int"))]);
        assert_eq!((list(&b).as_str(), r.pos.to_string().as_str()), ("d.t db.t!", "0-1-9"));
    }
}
