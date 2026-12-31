//! What names of tables and functions mean.

use super::sql;
use crate::app::App;
use crate::policy::Reads;
use crate::sql::Scan;
use crate::stats::{Digest, now_ms};
use dashmap::DashMap;
use std::sync::Arc;
use std::sync::atomic::{
    AtomicU64,
    Ordering::{Relaxed, SeqCst},
};

/// Returns something else each time.
pub const VOLATILE: u8 = 1;
/// Written in SQL or another language that can read tables, and does so for all we know.
pub const READS: u8 = 2;
/// The same, and may also write or change the session.
pub const ANYTHING: u8 = 4;

/// What the server says about functions that are not built in or that we don't know, by database and name.
#[derive(Default)]
pub struct Functions {
    all: DashMap<(String, String), (u8, u64)>,
    /// Is there a schema with the name of this user? By database.
    schemas: DashMap<(String, String), (bool, u64)>,
    /// Tables by database and name.
    tables: DashMap<(String, String), (Arc<Tables>, u64)>,
    /// Increases with each change, also when something is forgotten.
    pub epoch: AtomicU64,
    /// How often something has been forgotten.
    forgotten: AtomicU64,
}

/// All tables with the same name.
#[derive(Debug, Default, PartialEq)]
pub struct Tables {
    /// Where they are.
    pub schemas: Vec<String>,
    /// Who writes to one may change others: by a trigger, a rule, a foreign key, or because it is a view.
    pub spreads: bool,
    /// What it contains depends on others: a view, partition, or part of an inheritance.
    pub derived: bool,
}

/// Functions change rarely; look again after this time.
const AGAIN_MS: u64 = 300_000;
/// Schemas matter more.
const SCHEMA_AGAIN_MS: u64 = 60_000;
const MAX: usize = 50_000;

impl Functions {
    /// None = has to be asked for.
    pub fn get(&self, db: &str, name: &str) -> Option<u8> {
        let f = self.all.get(&(db.to_string(), name.to_string()))?;
        (now_ms() < f.1 + AGAIN_MS).then_some(f.0)
    }
    pub fn put(&self, db: &str, name: &str, flags: u8) {
        if self.all.len() > MAX {
            self.all.clear();
        }
        let old = self.all.insert((db.into(), name.into()), (flags, now_ms()));
        if old.is_none_or(|o| o.0 != flags) {
            self.epoch.fetch_add(1, Relaxed);
        }
    }
    /// Does "$user" in the search path mean anything? None = has to be asked for.
    pub fn own_schema(&self, db: &str, user: &str) -> Option<bool> {
        let f = self.schemas.get(&(db.to_string(), user.to_string()))?;
        (now_ms() < f.1 + SCHEMA_AGAIN_MS).then_some(f.0)
    }
    pub fn put_schema(&self, db: &str, user: &str, there: bool) {
        if self.schemas.len() > MAX {
            self.schemas.clear();
        }
        self.schemas.insert((db.into(), user.into()), (there, now_ms()));
    }
    pub fn tables(&self, db: &str, table: &str) -> Option<Arc<Tables>> {
        let f = self.tables.get(&(db.to_string(), table.to_string()))?;
        (now_ms() < f.1 + AGAIN_MS).then(|| f.0.clone())
    }
    pub fn put_table(&self, db: &str, table: &str, new: Tables) {
        if self.tables.len() > MAX {
            self.tables.clear();
        }
        let new = Arc::new(new);
        let old = self.tables.insert((db.into(), table.into()), (new.clone(), now_ms()));
        if old.is_none_or(|o| o.0 != new) {
            self.epoch.fetch_add(1, Relaxed);
        }
    }
    /// The question what is behind these names of tables.
    pub fn question_tables(names: &[String]) -> String {
        let list = names.iter().map(|n| format!("'{}'", n.replace('\'', "''"))).collect::<Vec<_>>().join(", ");
        format!(
            "select pg_catalog.lower(c.relname), pg_catalog.lower(n.nspname), (c.relkind in ('v', 'f') \
             or exists (select 1 from pg_catalog.pg_trigger t where t.tgrelid = c.oid and not t.tgisinternal) \
             or exists (select 1 from pg_catalog.pg_rewrite r where r.ev_class = c.oid and r.ev_type <> '1') \
             or exists (select 1 from pg_catalog.pg_constraint f where f.confrelid = c.oid and f.contype = 'f' \
             and (f.confdeltype in ('c', 'n', 'd') or f.confupdtype in ('c', 'n', 'd'))))::int, \
             (c.relkind in ('v', 'm', 'f', 'p') or exists (select 1 from pg_catalog.pg_inherits i \
             where c.oid in (i.inhrelid, i.inhparent)))::int \
             from pg_catalog.pg_class c join pg_catalog.pg_namespace n on n.oid = c.relnamespace \
             where c.relkind in ('r', 'p', 'v', 'm', 'f') and pg_catalog.lower(c.relname) in ({list}) \
             and n.nspname !~ '^pg_(toast|temp)'"
        )
    }
    /// To be read before the server is asked. Its answer is worth nothing if definitions change meanwhile.
    pub fn moment(&self) -> u64 {
        self.forgotten.load(SeqCst)
    }
    pub fn learn_tables(&self, db: &str, asked: &[String], rows: &[Vec<Option<String>>], moment: u64) {
        for n in asked {
            let mut t = Tables::default();
            for r in rows.iter().filter(|r| r.len() == 4 && r[0].as_ref() == Some(n)) {
                t.schemas.extend(r[1].clone());
                t.spreads |= r[2].as_deref() == Some("1");
                t.derived |= r[3].as_deref() == Some("1");
            }
            t.schemas.sort();
            self.put_table(db, n, t);
        }
        if self.moment() != moment {
            asked.iter().for_each(|n| drop(self.tables.remove(&(db.to_string(), n.clone()))));
        }
    }
    /// Definitions have changed.
    pub fn forget(&self) {
        self.all.clear();
        self.forget_tables();
    }
    /// After changes of tables or schemas.
    pub fn forget_tables(&self) {
        // First the number, for those who ask just now, then the epoch, for those who have used old knowledge.
        self.forgotten.fetch_add(1, SeqCst);
        self.schemas.clear();
        self.tables.clear();
        self.epoch.fetch_add(1, SeqCst);
    }
    /// The question for the server. Its answer has one row for each name that is a function of interest.
    pub fn question(names: &[String]) -> String {
        let list = names.iter().map(|n| format!("'{}'", n.replace('\'', "''"))).collect::<Vec<_>>().join(", ");
        // E'...' is not needed: a backslash matters only without standard_conforming_strings, and then we do not ask.
        format!(
            "select p.proname, bool_or(p.provolatile = 'v')::int, \
             bool_or(p.provolatile <> 'i' and l.lanname not in ('internal', 'c'))::int, \
             bool_or(p.provolatile = 'v' and l.lanname not in ('internal', 'c'))::int \
             from pg_catalog.pg_proc p join pg_catalog.pg_language l on l.oid = p.prolang \
             where pg_catalog.lower(p.proname) in ({list}) and p.provolatile <> 'i' \
             and (p.provolatile = 'v' or l.lanname not in ('internal', 'c')) group by 1"
        )
    }
    pub fn learn(&self, db: &str, asked: &[String], rows: &[Vec<Option<String>>], moment: u64) {
        for n in asked {
            let is = |r: &[Option<String>], i: usize| r.get(i).is_some_and(|v| v.as_deref() == Some("1"));
            let mut flags = 0;
            for r in rows.iter().filter(|r| r[0].as_ref().is_some_and(|x| x.to_lowercase() == *n)) {
                flags |= (is(r, 1) as u8 * VOLATILE) | (is(r, 2) as u8 * READS) | (is(r, 3) as u8 * ANYTHING);
            }
            self.put(db, n, flags);
        }
        if self.moment() != moment {
            asked.iter().for_each(|n| drop(self.all.remove(&(db.to_string(), n.clone()))));
        }
    }
}

/// How a session finds tables and functions.
#[derive(Clone)]
pub struct Names {
    /// Schemas to search. None = not known now.
    pub path: Option<Arc<[String]>>,
    pub functions: Arc<Functions>,
    /// What to take functions for that are not known, for example because definitions changed a moment ago.
    pub unknown: u8,
}

/// search_path as the server writes it, with the current user in place of "$user".
pub fn path(text: &str, user: &str) -> Arc<[String]> {
    let mut out: Vec<String> = vec![];
    let (mut one, mut quoted) = (String::new(), false);
    for c in text.chars().chain([',']) {
        match c {
            '"' => quoted = !quoted,
            ',' if !quoted => {
                let s = std::mem::take(&mut one);
                let s = if s == "$user" { user.to_lowercase() } else { s.to_lowercase() };
                if !s.is_empty() && !out.contains(&s) {
                    out.push(s);
                }
            }
            c if c.is_whitespace() && !quoted => {}
            c => one.push(c),
        }
    }
    out.into()
}

/// The name without a schema.
pub fn last_part(t: &str) -> &str {
    t.rsplit('.').next().unwrap_or(t)
}

const SYSTEM: &[&str] = &["pg_catalog", "information_schema", "pg_toast"];

impl Names {
    /// All tables that a name can mean: `database.schema.table`. None = not known.
    pub fn table(&self, db: &str, t: &str) -> Option<Vec<String>> {
        let db = db.to_lowercase();
        Some(match t.split('.').count() {
            1 if t.starts_with("pg_") => vec![format!("{db}.pg_catalog.{t}")],
            1 => self.path.as_ref()?.iter().map(|s| format!("{db}.{s}.{t}")).collect(),
            2 => vec![format!("{db}.{t}")],
            _ => vec![t.to_string()],
        })
    }
    pub fn needs_path(d: &Digest) -> bool {
        d.shape.tables.iter().any(|t| !t.contains('.') && !t.starts_with("pg_"))
    }
    /// Everything that is known about these functions.
    pub fn flags(&self, db: &str, functions: &[String]) -> u8 {
        functions.iter().fold(0, |f, n| f | self.functions.get(db, n).unwrap_or(self.unknown))
    }
    pub fn reads(&self, d: &Digest, db: &str) -> Reads {
        let f = self.flags(db, &d.shape.functions);
        let (mut tables, mut names, mut real) = (vec![], vec![], vec![]);
        let mut derived = false;
        let mut unknown = d.shape.tables_unknown || f & READS != 0;
        for t in &d.shape.tables {
            let v = self.table(db, t).unwrap_or_else(|| {
                unknown = true;
                vec![format!("{}.public.{t}", db.to_lowercase())]
            });
            // With an empty search path, the server will say that there is no such table.
            unknown |= v.is_empty();
            let about = self.functions.tables(db, last_part(t));
            derived |= about.as_ref().is_none_or(|t| t.derived);
            let there = about.filter(|_| v.len() > 1);
            let schema = |n: &String| n.split('.').nth(1).unwrap_or("").to_string();
            let i = there.and_then(|s| v.iter().position(|n| s.schemas.contains(&schema(n))));
            real.push(i.map_or(u16::MAX, |i| i as u16));
            names.push(v.len() as u16);
            tables.extend(v);
        }
        Reads {
            system: tables.iter().any(|t| SYSTEM.contains(&t.split('.').nth(1).unwrap_or(""))),
            names: names.iter().any(|n| *n != 1).then(|| names.into()),
            real: real.iter().any(|r| *r != u16::MAX).then(|| real.into()),
            tables: tables.into(),
            derived,
            unknown,
            nondeterministic: d.shape.nondeterministic || f & VOLATILE != 0,
        }
    }
}

/// For a statement that nobody runs: what can be said without asking a server.
pub fn understand(app: &App, q: &[u8], user: &str, db: &str) -> (Scan, Digest, Reads) {
    let sc = sql::scan(q, false);
    let d = Digest::with(q, &sc, sql::shape(q, &sc));
    let names = Names { path: Some(path("\"$user\", public", user)), functions: app.functions.clone(), unknown: 0 };
    let mut reads = names.reads(&d, db);
    // Where nobody has asked yet, it is most likely the table in public, which comes last.
    if let Some(n) = &reads.names {
        let known = |i: usize| reads.real.as_ref().map(|r| r[i]).filter(|r| *r != u16::MAX);
        reads.real = Some((0..n.len()).map(|i| known(i).unwrap_or(n[i].saturating_sub(1))).collect());
    }
    (sc, d, reads)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn search_path() {
        assert_eq!(path("\"$user\", public", "Joe")[..], ["joe", "public"]);
        assert_eq!(path("a, \"B, c\",a", "x")[..], ["a", "b, c"]);
        assert_eq!(path("\"\"", "x").len(), 0);
    }

    #[test]
    fn meanings() {
        let f = Arc::new(Functions::default());
        let row = |n: &str, f: [&str; 3]| [n, f[0], f[1], f[2]].map(|x| Some(x.to_string())).to_vec();
        f.learn(
            "Shop",
            &["f".into(), "g".into(), "h".into()],
            &[row("f", ["1", "1", "1"]), row("g", ["0", "1", "0"])],
            f.moment(),
        );
        // Definitions have changed while the server was asked.
        let before = f.moment();
        f.forget_tables();
        f.learn("Shop", &["late".into()], &[], before);
        f.learn_tables("Shop", &["late".into()], &[], before);
        assert!(f.get("Shop", "late").is_none() && f.tables("Shop", "late").is_none());
        assert_eq!(["f", "g", "h", "i"].map(|n| f.get("Shop", n)), [Some(7), Some(2), Some(0), None]);
        let n = Names { path: Some(path("\"$user\", public", "joe")), functions: f, unknown: 0 };
        let reads = |q: &str| {
            let sc = sql::scan(q.as_bytes(), false);
            n.reads(&Digest::with(q.as_bytes(), &sc, sql::shape(q.as_bytes(), &sc)), "Shop")
        };
        let r = reads("select * from t, s.u");
        assert_eq!(r.tables[..], ["shop.s.u", "shop.joe.t", "shop.public.t"]);
        assert_eq!(r.names.as_deref(), Some(&[1u16, 2][..]));
        assert_eq!(r.real, None);
        n.functions.put_table("Shop", "t", Tables { schemas: vec!["public".into(), "x".into()], ..Default::default() });
        assert_eq!(reads("select * from t, s.u").real.as_deref(), Some(&[u16::MAX, 1][..]));
        assert!(!r.unknown && !r.system && !r.nondeterministic);
        assert!(reads("select * from pg_class").system);
        assert!(reads("select g(1) from s.t").unknown);
    }
}
