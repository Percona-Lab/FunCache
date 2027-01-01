//! What may be cached, for whom and for how long.

use crate::config::Quota;
use crate::owned::{Key, Owners, Stop, Stops, check_owner};
use crate::sql::{Block, Hints};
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
    /// Ignore `/* sqlcache: */` comments from this user, and what its sessions set.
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

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QueryRule {
    /// Results may be up to this old. 0 = never cache. Without it, the rule says nothing about caching.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub ttl: Option<u64>,
    /// Up to this age, results may be used although the data has changed.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub min_ttl: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefetch: Option<bool>,
    /// Do not run it: every client gets an error.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub blocked: bool,
    /// What the error says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Database: at the same time, over all users and proxies. The next ones wait.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub database_running: Option<u64>,
    /// How long they wait before they fail. 0 = as long as it takes.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub database_wait: Option<u64>,
    /// Longest run time, shorter or longer than the limits of the user, the session and the server. 0 = no limit.
    #[serde(default, with = "dur", skip_serializing_if = "Option::is_none")]
    pub database_timeout: Option<u64>,
    /// Free text, for example the query itself.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}
impl QueryRule {
    /// Does it say anything?
    pub fn any(&self) -> bool {
        *self != QueryRule { note: self.note.clone(), ..Default::default() }
    }
    fn check(&self) -> anyhow::Result<()> {
        anyhow::ensure!(self.message.as_ref().is_none_or(|m| m.len() <= 300), "message: at most 300 bytes");
        anyhow::ensure!(self.message.is_none() || self.blocked, "a message needs blocked = true");
        anyhow::ensure!(
            self.database_running.is_none_or(|n| (1..=1_000_000).contains(&n)),
            "database_running: 1 to 1000000. To stop the query altogether, use blocked"
        );
        anyhow::ensure!(
            self.database_wait.is_none() || self.database_running.is_some(),
            "database_wait needs database_running"
        );
        Ok(())
    }
}

/// How long the server may run a query, in ms; 0 = no limit.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub struct RunLimit {
    pub ms: u64,
    /// Also if the client or the server has set a shorter one. Otherwise the shorter one counts.
    pub exact: bool,
}
impl RunLimit {
    pub fn at_most(ms: u64) -> Self {
        RunLimit { ms, exact: false }
    }
}

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default, deny_unknown_fields)]
pub struct Rules {
    pub users: BTreeMap<String, UserRule>,
    /// `db.table`, `db.*` or `*`, for PostgreSQL also `db.schema.table` and `db.schema.*`; the most specific entry applies.
    pub tables: BTreeMap<String, TableRule>,
    /// Keyed by query id, 16 hex digits.
    pub queries: BTreeMap<String, QueryRule>,
    /// Limits of the server group; what is not set here is as configured.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub quota: Option<Quota>,
    /// Limits of users in it. `*` = every user.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub user_quotas: BTreeMap<String, Quota>,
    /// Who manages a rule, by its name; see `owned`.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub owners: Owners,
    /// What was stopped or let in again in an emergency, for rules with an owner.
    #[serde(skip_serializing_if = "BTreeMap::is_empty")]
    pub emergency: Stops,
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
    Session,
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
    RulesUnknown,
    SessionOff,
    Blocked,
}

impl No {
    pub const COUNT: usize = 21;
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
        No::RulesUnknown,
        No::SessionOff,
        No::Blocked,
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
#[derive(Clone, Debug, PartialEq, Hash)]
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
    /// As they count.
    pub rules: Rules,
    /// As they are stored, if that is different because of emergencies.
    pub stored: Option<Arc<Rules>>,
    pub flushes: Flushes,
    pub generation: u64,
    /// The rules could not be read since the start. Nothing is cached: they may forbid it.
    pub unread: bool,
}

const SYSTEM: &[&str] = &["mysql", "information_schema", "performance_schema", "sys"];

/// Name used for a table everywhere: `db.table` in lower case.
pub fn qualify(table: &str, db: &str) -> String {
    if table.contains('.') { table.to_string() } else { format!("{}.{table}", db.to_lowercase()) }
}

/// What a query reads, as far as it is known.
#[derive(Clone, Debug, Default, PartialEq, Hash)]
pub struct Reads {
    /// Full names, in lower case: `db.table`, for PostgreSQL `db.schema.table`.
    pub tables: Arc<[String]>,
    /// How many of these names belong to each table of the query, if some have several: it is one of them,
    /// depending on what exists in the schemas of the search path.
    pub names: Option<Arc<[u16]>>,
    /// Which of them it is, for each table; as large as possible if that is not known.
    pub real: Option<Arc<[u16]>>,
    /// Some may depend on tables that are not in this list, like views.
    pub derived: bool,
    pub unknown: bool,
    pub nondeterministic: bool,
    /// Tables that describe the database.
    pub system: bool,
}
impl Reads {
    /// For MySQL, where the statement itself tells everything.
    pub fn new(d: &Digest, db: &str) -> Self {
        let tables: Arc<[String]> = d.shape.tables.iter().map(|t| qualify(t, db)).collect();
        Reads {
            system: tables.iter().any(|t| SYSTEM.contains(&t.split('.').next().unwrap_or(""))),
            tables,
            names: None,
            real: None,
            derived: false,
            unknown: d.shape.tables_unknown,
            nondeterministic: d.shape.nondeterministic,
        }
    }
    /// For MongoDB: names are always complete.
    pub fn mongodb(d: &Digest) -> Self {
        let system = |t: &String| {
            let (db, coll) = t.split_once('.').unwrap_or((t, ""));
            matches!(db, "admin" | "config" | "local") || coll.starts_with("system.")
        };
        Reads {
            system: d.shape.tables.iter().any(system),
            tables: d.shape.tables.clone().into(),
            unknown: d.shape.tables_unknown,
            nondeterministic: d.shape.nondeterministic,
            ..Default::default()
        }
    }
    /// The names of each table.
    fn each(&self) -> impl Iterator<Item = &[String]> {
        let n = self.names.as_ref().map_or(self.tables.len(), |n| n.len());
        let mut at = 0;
        (0..n).map(move |i| {
            let from = at;
            at += self.names.as_ref().map_or(1, |n| n[i] as usize);
            &self.tables[from..at]
        })
    }
}

impl Policy {
    /// What is stored, without emergencies.
    pub fn stored(&self) -> &Rules {
        self.stored.as_deref().unwrap_or(&self.rules)
    }
    /// The name of the rule for a table.
    pub fn table_key(&self, full: &str) -> Option<String> {
        let r = self.table_rule(full)?;
        self.rules.tables.iter().find(|t| std::ptr::eq(t.1, r)).map(|t| t.0.clone())
    }
    fn table_rule(&self, full: &str) -> Option<&TableRule> {
        let t = &self.rules.tables;
        if t.is_empty() {
            return None;
        }
        let mut wild = None;
        let mut head = full;
        while let (None, Some((h, _))) = (wild, head.rsplit_once('.')) {
            (wild, head) = (t.get(&format!("{h}.*")), h);
        }
        t.get(full).or(wild).or_else(|| t.get("*"))
    }

    /// The rule for a pattern.
    pub fn query(&self, d: &Digest) -> Option<&QueryRule> {
        let q = &self.rules.queries;
        if q.is_empty() { None } else { q.get(&d.id_text) }
    }
    pub fn blocked(&self, d: &Digest) -> bool {
        self.query(d).is_some_and(|q| q.blocked)
    }

    /// Does it matter for the rules which of these tables is meant?
    pub fn differ(&self, names: &[String]) -> bool {
        names.iter().any(|t| self.table_rule(t).is_some()) && names.iter().any(|t| self.table_rule(t).is_none())
    }

    pub fn group(&self, user: &str) -> Option<&str> {
        self.rules.users.get(user).and_then(|u| u.group.as_deref())
    }

    /// Hints count, unless the rules say that this user has none.
    fn hints(&self, user: &str, h: Hints) -> Hints {
        if self.rules.users.get(user).is_some_and(|u| u.ignore_comments) { Hints::default() } else { h }
    }

    /// Order: comment, query rule, then the table rules together with what the session has set, or else the user rule.
    /// The specific sources name one query, so they may allow more than the broad ones; `hard` table limits apply to
    /// all. A session can turn off everything but comments.
    pub fn decide(&self, user: &str, reads: &Reads, d: &Digest, hints: Hints) -> Result<Grant, No> {
        if self.blocked(d) {
            return Err(No::Blocked);
        }
        if let Some(b) = d.shape.block {
            return Err(No::Block(b));
        }
        if self.unread {
            return Err(No::RulesUnknown);
        }
        let ur = self.rules.users.get(user);
        let Hints { comment: dir, session } = self.hints(user, hints);
        let own = session.and_then(|s| s.ttl_ms);
        let qr = self.query(d);
        let explicit = match (dir.and_then(|d| d.ttl_ms), qr) {
            (Some(0), _) => return Err(No::CommentOff),
            (Some(t), _) => Some((t, Source::Comment)),
            (None, _) if own == Some(0) => return Err(No::SessionOff),
            (None, q) => match q.and_then(|q| q.ttl) {
                Some(0) => return Err(No::RuleOff),
                t => t.map(|t| (t, Source::Query)),
            },
        };
        if own.is_none() && explicit.is_none_or(|e| e.1 != Source::Comment) && ur.is_some_and(|u| u.ttl == Some(0)) {
            return Err(No::RuleOff);
        }
        let (mut soft_cap, mut hard_cap, mut all_listed) = (u64::MAX, u64::MAX, true);
        for (i, names) in reads.each().enumerate() {
            // A rule for a table that hides behind the same name does not permit anything, but it can limit.
            // If it is not known which one is meant, all need a rule.
            let real = reads.real.as_ref().and_then(|r| names.get(r[i] as usize));
            let mut listed = real.is_none() && !names.is_empty() && names.iter().all(|t| self.table_rule(t).is_some());
            for (t, r) in names.iter().filter_map(|t| Some((t, self.table_rule(t)?))) {
                let ttl = r.ttl.unwrap_or(0);
                soft_cap = soft_cap.min(ttl);
                if r.hard {
                    hard_cap = hard_cap.min(ttl);
                }
                listed |= real == Some(t);
            }
            all_listed &= listed;
        }
        let (ttl, source) = match explicit {
            Some((t, s)) => {
                // If the tables cannot be determined, a hard limit might be missed.
                if reads.unknown && self.rules.tables.values().any(|t| t.hard) {
                    return Err(No::TablesUnknown);
                }
                (t.min(hard_cap), s)
            }
            None => {
                let user_ttl = own.or(ur.and_then(|u| u.ttl));
                if user_ttl.is_none() && self.rules.tables.is_empty() {
                    return Err(No::NoRule);
                }
                if reads.unknown {
                    return Err(No::TablesUnknown);
                }
                if reads.tables.is_empty() {
                    return Err(No::NoTables);
                }
                if reads.nondeterministic {
                    return Err(No::Nondeterministic);
                }
                if reads.system {
                    return Err(No::SystemTable);
                }
                match user_ttl {
                    Some(t) if soft_cap < t => (soft_cap, Source::Table),
                    Some(t) => (t, if own.is_some() { Source::Session } else { Source::User }),
                    None if all_listed => (soft_cap, Source::Table),
                    None => return Err(No::NoRule),
                }
            }
        };
        if ttl == 0 {
            return Err(No::TableLimit);
        }
        let prefetch = dir.and_then(|d| d.prefetch).or(qr.and_then(|q| q.prefetch));
        let prefetch = prefetch.or(session.and_then(|s| s.prefetch));
        Ok(Grant { ttl_ms: ttl.min(MAX_TTL_MS), source, prefetch })
    }

    /// Order: comment, query rule, table rule, session, user rule, default of the group. A `hard` table rule also limits the
    /// first two.
    pub fn mins(&self, user: &str, d: &Digest, reads: &Reads, hints: Hints, default: u64) -> Mins {
        let ur = self.rules.users.get(user);
        let Hints { comment: dir, session } = self.hints(user, hints);
        let explicit = dir.and_then(|d| d.min_ttl_ms).or_else(|| self.query(d).and_then(|q| q.min_ttl));
        let base = explicit.or(session.and_then(|s| s.min_ttl_ms)).or(ur.and_then(|u| u.min_ttl)).unwrap_or(default);
        let one = |t: &String| match (explicit, self.table_rule(t)) {
            (Some(e), Some(TableRule { min_ttl: Some(m), hard: true, .. })) => e.min(*m),
            (None, Some(TableRule { min_ttl: Some(m), .. })) => *m,
            _ => base,
        };
        let each: Arc<[u64]> = reads.tables.iter().map(one).collect();
        let unknown = reads.unknown;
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
    /// Who manages the rule with this name.
    Owner(String, Option<String>),
    /// Also by the name of the rule.
    Stop(String, Option<Stop>),
    FlushAll,
    FlushTable(String),
    FlushQuery(String),
}

impl Change {
    /// Bring names into the form used for lookups and reject what could never match.
    /// `pg`: for PostgreSQL, where tables are in schemas.
    pub fn check(mut self, pg: bool) -> anyhow::Result<Self> {
        let parts = |n: &str| n.split('.').filter(|p| !p.is_empty()).count();
        let wild = |n: &str| n == "*" || n.ends_with(".*") && parts(n) == n.split('.').count();
        match &mut self {
            Change::User(n, _) => anyhow::ensure!(!n.is_empty(), "empty user name"),
            Change::Table(n, _) => {
                *n = n.to_lowercase();
                if pg {
                    let ok = parts(n) == 3 || wild(n) && parts(n) < 3;
                    anyhow::ensure!(ok, "use database.schema.table, database.schema.*, database.* or *");
                } else {
                    anyhow::ensure!(n == "*" || parts(n) == 2, "use db.table, db.* or *");
                }
            }
            Change::FlushTable(n) => {
                *n = n.to_lowercase();
                match pg {
                    true => anyhow::ensure!(parts(n) == 3, "use database.schema.table"),
                    false => anyhow::ensure!(parts(n) == 2, "use db.table"),
                }
            }
            Change::Query(n, _) | Change::FlushQuery(n) => {
                *n = n.to_lowercase();
                anyhow::ensure!(
                    n.len() == 16 && n.bytes().all(|b| b.is_ascii_hexdigit()),
                    "a query id has 16 hex digits"
                );
                if let Change::Query(_, Some(q)) = &self {
                    q.check()?;
                }
            }
            Change::Quota(n, q) => {
                anyhow::ensure!(n.as_deref() != Some(""), "empty user name");
                q.iter().try_for_each(Quota::check)?;
            }
            Change::Owner(n, o) => {
                anyhow::ensure!(Key::parse(n).is_some(), "no such kind of rule: {n}");
                o.iter().try_for_each(|o| check_owner(o))?;
            }
            Change::Stop(n, _) => anyhow::ensure!(Key::parse(n).is_some(), "no such kind of rule: {n}"),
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
            Change::Owner(k, v) => put(&mut r.owners, k, v),
            Change::Stop(k, v) => put(&mut r.emergency, k, v),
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
            .chain(self.owners.into_iter().map(|(k, v)| Change::Owner(k, Some(v))))
            .chain(self.emergency.into_iter().map(|(k, v)| Change::Stop(k, Some(v))))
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

    #[test]
    fn rules_that_only_limit() {
        let id = |q: &str| Digest::new(q.as_bytes(), &sql::scan(q.as_bytes(), false)).id_text.clone();
        let (q, w) = ("select a from t where id=1", "delete from t where id=1");
        let mut p = policy(&format!(
            "tables = {{ 'shop.t' = {{ ttl = '5s' }} }}\n\
             queries = {{ '{}' = {{ database_running = 2, database_timeout = '5m' }}, '{}' = {{ blocked = true }} }}",
            id(q),
            id(w)
        ));
        let decide = |p: &Policy, q: &str| {
            let sc = sql::scan(q.as_bytes(), false);
            let d = Digest::new(q.as_bytes(), &sc);
            let h = Hints { comment: sc.directive, session: None };
            p.decide("u", &Reads::new(&d, "Shop"), &d, h).map(|g| (g.ttl_ms, g.source))
        };
        // Such a rule says nothing about caching: that is left to the others.
        assert_eq!(decide(&p, q), Ok((5_000, Source::Table)));
        assert_eq!(decide(&p, w), Err(No::Blocked));
        p.rules.queries.get_mut(&id(q)).unwrap().blocked = true;
        assert_eq!(decide(&p, "/* sqlcache: ttl=9s */ select a from t where id=7"), Err(No::Blocked));
        let bad = |t: &str| Change::Query(id(q), Some(toml::from_str(t).unwrap())).check(false).is_err();
        assert!(bad("database_running = 0") && bad("database_wait = '1s'") && bad("message = 'x'"));
        assert!(!bad("blocked = true\nmessage = 'x'\ndatabase_running = 1\ndatabase_wait = '0s'"));
        let empty: QueryRule = toml::from_str("note = 'x'").unwrap();
        assert!(!empty.any());
    }

    fn policy(t: &str) -> Policy {
        Policy { rules: toml::from_str(t).unwrap(), ..Default::default() }
    }
    fn ask(p: &Policy, user: &str, q: &str) -> Result<(u64, Source), No> {
        let s = sql::scan(q.as_bytes(), false);
        let d = Digest::new(q.as_bytes(), &s);
        let h = Hints { comment: s.directive, session: None };
        p.decide(user, &Reads::new(&d, "Shop"), &d, h).map(|g| (g.ttl_ms, g.source))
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

    /// What docs/query-rules.md says about ids.
    #[test]
    fn same_id() {
        let id = |q: &str| Digest::new(q.as_bytes(), &sql::scan(q.as_bytes(), false)).id_text.clone();
        let a = id("select * from items where id = 7");
        for q in [
            "SELECT * FROM items WHERE id = 8",
            "/* sqlcache: ttl=5s */ select *\n  from items where id=7 -- x",
            "select * from items where id = 'x'",
        ] {
            assert_eq!(id(q), a, "{q}");
        }
        for q in [
            "select a from items where id = 7",
            "select * from Items2 where id = 7",
            "select * from items where id > 7",
        ] {
            assert_ne!(id(q), a, "{q}");
        }
    }
    #[test]
    fn hints_of_a_session() {
        let q = "select a from items where id=7";
        let id = Digest::new(q.as_bytes(), &sql::scan(q.as_bytes(), false)).id_text.clone();
        let p = policy(&format!(
            r#"users = {{ app = {{ ttl = "10s", min_ttl = "3s" }}, never = {{ ttl = 0 }}, deaf = {{ ttl = "9s", ignore_comments = true }} }}
            tables = {{ "shop.stock" = {{ ttl = "2s", min_ttl = "1s" }} }}
            queries = {{ "{id}" = {{ ttl = "3s" }} }}"#
        ));
        let ask = |user: &str, set: &str, q: &str| {
            let s = sql::scan(q.as_bytes(), false);
            let d = Digest::new(q.as_bytes(), &s);
            let h = Hints { comment: s.directive, session: sql::session_directive(set) };
            let r = Reads::new(&d, "Shop");
            (p.decide(user, &r, &d, h).map(|g| (g.ttl_ms, g.source, g.prefetch)), p.mins(user, &d, &r, h, 0).least)
        };
        use Source::*;
        let (other, set) = ("select * from other", "ttl=30s, min_ttl=5s, prefetch=off");
        assert_eq!(ask("bob", "", other).0, Err(No::NoRule));
        assert_eq!(ask("bob", set, other), (Ok((30_000, Session, Some(false))), 5_000));
        // In place of the rule for the user, longer or shorter.
        assert_eq!(ask("app", set, other), (Ok((30_000, Session, Some(false))), 5_000));
        assert_eq!(ask("app", "min_ttl=1s", other), (Ok((10_000, User, None)), 1_000));
        assert_eq!(ask("never", set, other).0, Ok((30_000, Session, Some(false))));
        assert_eq!(ask("deaf", set, other), (Ok((9_000, User, None)), 0));
        // Rules for tables limit it; a comment and a rule for the query count more.
        assert_eq!(ask("bob", set, "select * from stock"), (Ok((2_000, Table, Some(false))), 1_000));
        assert_eq!(ask("bob", set, q).0, Ok((3_000, Query, Some(false))));
        assert_eq!(
            ask("bob", set, "/* sqlcache: ttl=1s, prefetch */ select * from other").0,
            Ok((1_000, Comment, Some(true)))
        );
        // Off is for all but comments.
        assert_eq!((ask("app", "off", other).0, ask("app", "off", q).0), (Err(No::SessionOff), Err(No::SessionOff)));
        assert_eq!(ask("app", "off", "/* sqlcache: ttl=1s */ select * from other").0, Ok((1_000, Comment, None)));
        assert_eq!(ask("bob", set, "select now() from other").0, Err(No::Nondeterministic));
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
            let m = p.mins(user, &d, &Reads::new(&d, "Shop"), Hints { comment: s.directive, session: None }, 1_000);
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
        assert!(Change::Table("nodb".into(), None).check(false).is_err());
        assert!(Change::FlushQuery("xyz".into()).check(false).is_err());
    }
}
