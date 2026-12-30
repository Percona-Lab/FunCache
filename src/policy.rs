//! What may be cached, for whom and for how long.

use crate::config::Quota;
use crate::sql::{Block, Directive};
use crate::stats::Digest;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;

/// Longest accepted TTL. Also bounds how long write and flush marks must be remembered.
pub const MAX_TTL_MS: u64 = 24 * 3600 * 1000;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum InTransaction {
    /// Statements inside a transaction always go to the server.
    Never,
    /// Use the cache in a transaction until its first write.
    UntilWrite,
}

/// Durations are written as "500ms", "10s", "5m" in files and in the API.
mod dur {
    use serde::{Deserialize, Deserializer, Serializer, de::Error};
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum D {
        S(String),
        N(f64),
    }
    pub fn text(v: u64) -> String {
        if v % 1000 == 0 { format!("{}s", v / 1000) } else { format!("{v}ms") }
    }
    pub fn deserialize<'d, D2: Deserializer<'d>>(d: D2) -> Result<Option<u64>, D2::Error> {
        let v = match Option::<D>::deserialize(d)? {
            None => return Ok(None),
            Some(D::N(n)) if n >= 0.0 => (n * 1000.0) as u64,
            Some(D::N(_)) => return Err(D2::Error::custom("negative duration")),
            Some(D::S(s)) => crate::sql::parse_duration_ms(&s)
                .ok_or_else(|| D2::Error::custom(format!("bad duration {s:?}, use e.g. 500ms, 10s, 5m, 1h")))?,
        };
        if v > super::MAX_TTL_MS {
            return Err(D2::Error::custom("duration is longer than 24h"));
        }
        Ok(Some(v))
    }
    pub fn serialize<S: Serializer>(v: &Option<u64>, s: S) -> Result<S::Ok, S::Error> {
        match v {
            Some(v) => s.serialize_str(&text(*v)),
            None => s.serialize_none(),
        }
    }
}

pub use dur::text as duration;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct UserRule {
    /// All cacheable queries of this user may be up to this old. 0 = never cache for this user.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub ttl: Option<u64>,
    /// Up to this age, results may be used although the data has changed.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub min_ttl: Option<u64>,
    /// Users of one group share cached results. Without a group every user has a private cache.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Ignore `/* sqlcache: */` comments from this user.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub ignore_comments: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub in_transaction: Option<InTransaction>,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TableRule {
    /// Data of this table may be up to this old. 0 = never cache.
    #[serde(with = "dur")]
    pub ttl: Option<u64>,
    /// Changes of this table do not matter until a result is this old.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub min_ttl: Option<u64>,
    /// The limit also applies to query rules and to comments.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub hard: bool,
}

#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRule {
    #[serde(with = "dur")]
    pub ttl: Option<u64>,
    /// Up to this age, results may be used although the data has changed.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub min_ttl: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefetch: Option<bool>,
    /// Free text, for example the query itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Rules {
    pub users: BTreeMap<String, UserRule>,
    /// `db.table`, `db.*` or `*`; the most specific entry applies.
    pub tables: BTreeMap<String, TableRule>,
    /// Keyed by query id, 16 hex digits.
    pub queries: BTreeMap<String, QueryRule>,
    /// Limits of the server group; what is not set here is as configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota: Option<Quota>,
    /// Limits of users in it. `*` = every user.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub user_quotas: BTreeMap<String, Quota>,
}

/// Results produced before these times (ms since epoch) must not be used any more.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct Flushes {
    pub all: u64,
    pub tables: BTreeMap<String, u64>,
    pub queries: BTreeMap<String, u64>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Source {
    Comment,
    Query,
    User,
    Table,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum No {
    Block(Block),
    NoRule,
    RuleOff,
    CommentOff,
    TableLimit,
    Nondeterministic,
    NoTables,
    TablesUnknown,
    SystemTable,
    InTransaction,
    SessionState,
}

impl No {
    pub const COUNT: usize = 18;
    pub const ALL: [No; No::COUNT] = [
        No::Block(Block::NotSelect),
        No::Block(Block::MultiStatement),
        No::Block(Block::LockingRead),
        No::Block(Block::SelectInto),
        No::Block(Block::SessionFunction),
        No::Block(Block::SessionVariable),
        No::Block(Block::CalcFoundRows),
        No::Block(Block::Unparsed),
        No::NoRule,
        No::RuleOff,
        No::CommentOff,
        No::TableLimit,
        No::Nondeterministic,
        No::NoTables,
        No::TablesUnknown,
        No::SystemTable,
        No::InTransaction,
        No::SessionState,
    ];
    /// Position in `ALL`.
    pub fn index(self) -> usize {
        No::ALL.iter().position(|n| *n == self).unwrap_or(0)
    }
    pub fn name(self) -> String {
        match self {
            No::Block(b) => crate::stats::name(&b),
            n => crate::stats::name(&n),
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Grant {
    pub ttl_ms: u64,
    pub source: Source,
    pub prefetch: Option<bool>,
}

/// From which age on a result is given up when its tables change.
#[derive(Clone, Debug, PartialEq)]
pub struct Mins {
    /// For each table of the query.
    pub each: Arc<[u64]>,
    /// The smallest: for changes that could be in any table.
    pub least: u64,
    /// It is not known which tables the query reads.
    pub unknown: bool,
}

/// The current rules, ready for lookups. Replaced as a whole when anything changes.
#[derive(Clone, Debug, Default)]
pub struct Policy {
    pub rules: Rules,
    pub flushes: Flushes,
    pub generation: u64,
}

const SYSTEM: &[&str] = &["mysql", "information_schema", "performance_schema", "sys"];

/// Name used for a table everywhere: `db.table` in lower case.
pub fn qualify(table: &str, db: &str) -> String {
    if table.contains('.') { table.to_string() } else { format!("{}.{table}", db.to_lowercase()) }
}

impl Policy {
    fn table_rule(&self, full: &str) -> Option<&TableRule> {
        let t = &self.rules.tables;
        if t.is_empty() {
            return None;
        }
        t.get(full).or_else(|| t.get(&format!("{}.*", full.split('.').next().unwrap_or("")))).or_else(|| t.get("*"))
    }

    pub fn group(&self, user: &str) -> Option<&str> {
        self.rules.users.get(user).and_then(|u| u.group.as_deref())
    }

    /// Order: comment, query rule, then the user and table rules together. The specific sources name one
    /// query, so they may allow more than the broad ones; `hard` table limits apply to all.
    pub fn decide(&self, user: &str, db: &str, d: &Digest, dir: Option<Directive>) -> Result<Grant, No> {
        if let Some(b) = d.shape.block {
            return Err(No::Block(b));
        }
        let ur = self.rules.users.get(user);
        let dir = dir.filter(|_| !ur.is_some_and(|u| u.ignore_comments));
        let qr = self.rules.queries.get(&d.id_text);
        let explicit = match (dir.and_then(|d| d.ttl_ms), qr) {
            (Some(0), _) => return Err(No::CommentOff),
            (Some(t), _) => Some((t, Source::Comment)),
            (None, Some(q)) => match q.ttl.unwrap_or(0) {
                0 => return Err(No::RuleOff),
                t => Some((t, Source::Query)),
            },
            (None, None) => None,
        };
        if explicit.is_none_or(|e| e.1 != Source::Comment) && ur.is_some_and(|u| u.ttl == Some(0)) {
            return Err(No::RuleOff);
        }
        let (mut soft_cap, mut hard_cap, mut all_listed) = (u64::MAX, u64::MAX, true);
        for t in &d.shape.tables {
            match self.table_rule(&qualify(t, db)) {
                Some(r) => {
                    let ttl = r.ttl.unwrap_or(0);
                    soft_cap = soft_cap.min(ttl);
                    if r.hard {
                        hard_cap = hard_cap.min(ttl);
                    }
                }
                None => all_listed = false,
            }
        }
        let (ttl, source) = match explicit {
            Some((t, s)) => {
                // If the tables cannot be determined, a hard limit might be missed.
                if d.shape.tables_unknown && self.rules.tables.values().any(|t| t.hard) {
                    return Err(No::TablesUnknown);
                }
                (t.min(hard_cap), s)
            }
            None => {
                let user_ttl = ur.and_then(|u| u.ttl);
                if user_ttl.is_none() && self.rules.tables.is_empty() {
                    return Err(No::NoRule);
                }
                if d.shape.tables_unknown {
                    return Err(No::TablesUnknown);
                }
                if d.shape.tables.is_empty() {
                    return Err(No::NoTables);
                }
                if d.shape.nondeterministic {
                    return Err(No::Nondeterministic);
                }
                if d.shape.tables.iter().any(|t| SYSTEM.contains(&qualify(t, db).split('.').next().unwrap_or(""))) {
                    return Err(No::SystemTable);
                }
                match user_ttl {
                    Some(t) if soft_cap < t => (soft_cap, Source::Table),
                    Some(t) => (t, Source::User),
                    None if all_listed => (soft_cap, Source::Table),
                    None => return Err(No::NoRule),
                }
            }
        };
        if ttl == 0 {
            return Err(No::TableLimit);
        }
        let prefetch = dir.and_then(|d| d.prefetch).or(qr.and_then(|q| q.prefetch));
        Ok(Grant { ttl_ms: ttl.min(MAX_TTL_MS), source, prefetch })
    }

    /// Order: comment, query rule, table rule, user rule, default of the group. A `hard` table rule also limits the
    /// first two. `tables` are those of the query, with their databases.
    pub fn mins(&self, user: &str, d: &Digest, tables: &[String], dir: Option<Directive>, default: u64) -> Mins {
        let ur = self.rules.users.get(user);
        let dir = dir.filter(|_| !ur.is_some_and(|u| u.ignore_comments));
        let explicit =
            dir.and_then(|d| d.min_ttl_ms).or_else(|| self.rules.queries.get(&d.id_text).and_then(|q| q.min_ttl));
        let base = explicit.or(ur.and_then(|u| u.min_ttl)).unwrap_or(default);
        let one = |t: &String| match (explicit, self.table_rule(t)) {
            (Some(e), Some(TableRule { min_ttl: Some(m), hard: true, .. })) => e.min(*m),
            (None, Some(TableRule { min_ttl: Some(m), .. })) => *m,
            _ => base,
        };
        let each: Arc<[u64]> = tables.iter().map(one).collect();
        let unknown = d.shape.tables_unknown;
        let least = each.iter().copied().min().unwrap_or(base);
        Mins { least: if unknown { least.min(base) } else { least }, each, unknown }
    }

    /// Newest flush that concerns a result.
    pub fn flushed_at(&self, digest: &str, tables: &[String]) -> u64 {
        let f = &self.flushes;
        let mut t = f.all;
        if !f.queries.is_empty() {
            t = t.max(f.queries.get(digest).copied().unwrap_or(0));
        }
        if !f.tables.is_empty() {
            for x in tables {
                t = t.max(f.tables.get(x).copied().unwrap_or(0));
            }
        }
        t
    }
}

/// One change to the shared state.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Change {
    User(String, Option<UserRule>),
    Table(String, Option<TableRule>),
    Query(String, Option<QueryRule>),
    /// Of a user, or of the whole group.
    Quota(Option<String>, Option<Quota>),
    FlushAll,
    FlushTable(String),
    FlushQuery(String),
}

impl Change {
    /// Bring names into the form used for lookups and reject what could never match.
    pub fn check(mut self) -> anyhow::Result<Self> {
        match &mut self {
            Change::User(n, _) => anyhow::ensure!(!n.is_empty(), "empty user name"),
            Change::Table(n, _) => {
                *n = n.to_lowercase();
                anyhow::ensure!(
                    n == "*" || n.split('.').filter(|p| !p.is_empty()).count() == 2,
                    "use db.table, db.* or *"
                );
            }
            Change::FlushTable(n) => {
                *n = n.to_lowercase();
                anyhow::ensure!(n.split('.').filter(|p| !p.is_empty()).count() == 2, "use db.table");
            }
            Change::Query(n, _) | Change::FlushQuery(n) => {
                *n = n.to_lowercase();
                anyhow::ensure!(
                    n.len() == 16 && n.bytes().all(|b| b.is_ascii_hexdigit()),
                    "a query id has 16 hex digits"
                );
            }
            Change::Quota(n, q) => {
                anyhow::ensure!(n.as_deref() != Some(""), "empty user name");
                q.iter().try_for_each(Quota::check)?;
            }
            Change::FlushAll => {}
        }
        Ok(self)
    }

    pub fn apply(&self, r: &mut Rules, f: &mut Flushes, now: u64) {
        fn put<V: Clone>(m: &mut BTreeMap<String, V>, k: &str, v: &Option<V>) {
            match v {
                Some(v) => m.insert(k.into(), v.clone()),
                None => m.remove(k),
            };
        }
        match self {
            Change::User(k, v) => put(&mut r.users, k, v),
            Change::Table(k, v) => put(&mut r.tables, k, v),
            Change::Query(k, v) => put(&mut r.queries, k, v),
            Change::Quota(Some(k), v) => put(&mut r.user_quotas, k, v),
            Change::Quota(None, v) => r.quota = v.clone(),
            Change::FlushAll => f.all = now,
            Change::FlushTable(t) => drop(f.tables.insert(t.clone(), now)),
            Change::FlushQuery(q) => drop(f.queries.insert(q.clone(), now)),
        }
    }
}

impl Rules {
    pub fn changes(self) -> impl Iterator<Item = Change> {
        (self.users.into_iter().map(|(k, v)| Change::User(k, Some(v))))
            .chain(self.tables.into_iter().map(|(k, v)| Change::Table(k, Some(v))))
            .chain(self.queries.into_iter().map(|(k, v)| Change::Query(k, Some(v))))
            .chain(self.user_quotas.into_iter().map(|(k, v)| Change::Quota(Some(k), Some(v))))
            .chain(self.quota.map(|q| Change::Quota(None, Some(q))))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reasons_have_names() {
        let names: std::collections::HashSet<_> = No::ALL.iter().map(|n| n.name()).collect();
        assert_eq!(names.len(), No::COUNT);
        assert!(No::ALL.iter().enumerate().all(|(i, n)| n.index() == i));
    }
    use crate::{sql, stats::Digest};

    fn policy(t: &str) -> Policy {
        Policy { rules: toml::from_str(t).unwrap(), ..Default::default() }
    }
    fn ask(p: &Policy, user: &str, q: &str) -> Result<(u64, Source), No> {
        let s = sql::scan(q.as_bytes(), false);
        let d = Digest::new(q.as_bytes(), &s);
        p.decide(user, "Shop", &d, s.directive).map(|g| (g.ttl_ms, g.source))
    }

    #[test]
    fn user_and_table_rules() {
        let p = policy(
            r#"users = { app = { ttl = "10s" }, admin = { ttl = 0 } }
            tables = { "shop.items" = { ttl = "60s" }, "shop.stock" = { ttl = "2s" }, "shop.cash" = { ttl = 0, hard = true }, "ref.*" = { ttl = "5m" } }"#,
        );
        use Source::*;
        assert_eq!(ask(&p, "app", "select * from other"), Ok((10_000, User)));
        assert_eq!(ask(&p, "app", "select * from items"), Ok((10_000, User)));
        assert_eq!(ask(&p, "app", "select * from items, stock"), Ok((2_000, Table)));
        assert_eq!(ask(&p, "bob", "select * from items, ref.x"), Ok((60_000, Table)));
        assert_eq!(ask(&p, "bob", "select * from items, other"), Err(No::NoRule));
        assert_eq!(ask(&p, "app", "select * from cash"), Err(No::TableLimit));
        assert_eq!(ask(&p, "app", "/* sqlcache: ttl=5s */ select * from cash"), Err(No::TableLimit));
        assert_eq!(ask(&p, "app", "/* sqlcache: ttl=5s */ select * from stock"), Ok((5_000, Comment)));
        assert_eq!(ask(&p, "app", "/* sqlcache: off */ select * from items"), Err(No::CommentOff));
        assert_eq!(ask(&p, "admin", "select * from items"), Err(No::RuleOff));
        assert_eq!(ask(&p, "app", "select now() from items"), Err(No::Nondeterministic));
        assert_eq!(ask(&p, "app", "/* sqlcache: ttl=1s */ select now() from items"), Ok((1_000, Comment)));
        assert_eq!(ask(&p, "app", "select 1"), Err(No::NoTables));
        assert_eq!(ask(&p, "app", "select * from mysql.user"), Err(No::SystemTable));
        assert_eq!(ask(&p, "app", "select * from items for update"), Err(No::Block(Block::LockingRead)));
    }

    #[test]
    fn query_rules() {
        let q = "select a from cash where id=7";
        let id = Digest::new(q.as_bytes(), &sql::scan(q.as_bytes(), false)).id_text.clone();
        let p = policy(&format!("[queries]\n\"{id}\" = {{ ttl = \"3s\" }}\n[tables]\n\"shop.cash\" = {{ ttl = 0 }}"));
        assert_eq!(ask(&p, "x", "select a from cash where id=8"), Ok((3_000, Source::Query)));
        assert_eq!(ask(&p, "x", "select b from cash where id=8"), Err(No::TableLimit));
    }

    #[test]
    fn how_long_changes_do_not_matter() {
        let p = policy(
            r#"users = { app = { ttl = "10s", min_ttl = "3s" } }
            tables = { "shop.hits" = { ttl = "60s", min_ttl = "9s" }, "shop.cash" = { ttl = "5s", min_ttl = 0, hard = true } }"#,
        );
        let ask = |p: &Policy, user: &str, q: &str| {
            let s = sql::scan(q.as_bytes(), false);
            let d = Digest::new(q.as_bytes(), &s);
            let t: Vec<_> = d.shape.tables.iter().map(|t| qualify(t, "Shop")).collect();
            let m = p.mins(user, &d, &t, s.directive, 1_000);
            (m.each.to_vec(), m.least)
        };
        assert_eq!(ask(&p, "app", "select * from hits, items, cash"), (vec![0, 9_000, 3_000], 0));
        assert_eq!(ask(&p, "bob", "select * from hits, items"), (vec![9_000, 1_000], 1_000));
        let q = "/* sqlcache: ttl=1m, min_ttl=20s */ select * from hits, items";
        assert_eq!(ask(&p, "app", q), (vec![20_000, 20_000], 20_000));
        assert_eq!(ask(&p, "app", &format!("{q}, cash")), (vec![0, 20_000, 20_000], 0));
        assert_eq!(ask(&p, "app", "select 1"), (vec![], 3_000));
        let s = sql::scan(q.as_bytes(), false);
        let id = Digest::new(q.as_bytes(), &s).id_text.clone();
        let p = policy(&format!("[queries]\n\"{id}\" = {{ ttl = \"3s\", min_ttl = \"2s\" }}"));
        assert_eq!(ask(&p, "app", &q[q.find("select").unwrap()..]).1, 2_000);
    }

    #[test]
    fn bad_input() {
        assert!(toml::from_str::<Rules>("[tables]\n\"a.b\" = { ttl = \"5 parsecs\" }").is_err());
        assert!(toml::from_str::<Rules>("[tables]\n\"a.b\" = { tll = \"5s\" }").is_err());
        assert!(Change::Table("nodb".into(), None).check().is_err());
        assert!(Change::FlushQuery("xyz".into()).check().is_err());
    }
}
