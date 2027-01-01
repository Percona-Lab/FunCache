//! Rules that belong to somebody: to files in Git, for example, from where a program sets them again and again. They live
//! next to those that people set while FunCache runs, and neither side may lose its rules to the other.
//!
//! A rule is stored as if it had no owner, and the owner apart from it, because versions before 27.1.2 drop rules with
//! fields that they do not know. Everything here decides what to change from what is stored, in one transaction.

use crate::config::Quota;
use crate::policy::{Change, QueryRule, Rules};
use anyhow::{Result, bail, ensure};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use std::collections::{BTreeMap, BTreeSet};

/// What can always be set live, and then counts more than the rule, until it is taken back.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Stop {
    /// Of a server group or a user.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub suspended: Option<bool>,
    /// Of a query, and what the error says.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The name of a rule: what comes after /v1/rules/ in its address.
#[derive(Clone, Debug, PartialEq)]
pub enum Key {
    User(String),
    Table(String),
    Query(String),
    Quota(Option<String>),
}
impl Key {
    pub fn path(&self) -> String {
        match self {
            Key::User(n) => format!("users/{n}"),
            Key::Table(n) => format!("tables/{n}"),
            Key::Query(n) => format!("queries/{n}"),
            Key::Quota(Some(n)) => format!("quota/{n}"),
            Key::Quota(None) => "quota".into(),
        }
    }
    pub fn parse(path: &str) -> Option<Self> {
        let (kind, name) = path.split_once('/').unwrap_or((path, ""));
        Some(match (kind, name) {
            ("quota", "") => Key::Quota(None),
            (_, "") => return None,
            ("users", n) => Key::User(n.into()),
            ("tables", n) => Key::Table(n.into()),
            ("queries", n) => Key::Query(n.into()),
            ("quota", n) => Key::Quota(Some(n.into())),
            _ => return None,
        })
    }
    pub fn of(c: &Change) -> Option<Self> {
        Some(match c {
            Change::User(n, _) => Key::User(n.clone()),
            Change::Table(n, _) => Key::Table(n.clone()),
            Change::Query(n, _) => Key::Query(n.clone()),
            Change::Quota(n, _) => Key::Quota(n.clone()),
            _ => return None,
        })
    }
    fn emergencies(&self) -> &'static [&'static str] {
        match self {
            Key::Query(_) => &["blocked", "message"],
            Key::Quota(_) => &["suspended"],
            _ => &[],
        }
    }
    /// The rule, if there is one.
    fn get(&self, r: &Rules) -> Option<Value> {
        let v = match self {
            Key::User(n) => r.users.get(n).map(serde_json::to_value),
            Key::Table(n) => r.tables.get(n).map(serde_json::to_value),
            Key::Query(n) => r.queries.get(n).map(serde_json::to_value),
            Key::Quota(Some(n)) => r.user_quotas.get(n).map(serde_json::to_value),
            Key::Quota(None) => r.quota.as_ref().map(serde_json::to_value),
        };
        v.and_then(|v| v.ok())
    }
    fn set(&self, v: Option<Value>) -> Result<Change> {
        Ok(match self {
            Key::User(n) => Change::User(n.clone(), v.map(serde_json::from_value).transpose()?),
            Key::Table(n) => Change::Table(n.clone(), v.map(serde_json::from_value).transpose()?),
            Key::Query(n) => {
                let r: Option<QueryRule> = v.map(serde_json::from_value).transpose()?;
                Change::Query(n.clone(), r.filter(|r| r.any()))
            }
            Key::Quota(n) => {
                let q: Option<Quota> = v.map(serde_json::from_value).transpose()?;
                Change::Quota(n.clone(), q.filter(|q| *q != Quota::default()))
            }
        })
    }
}

impl Rules {
    /// With what has been stopped or let in again in an emergency.
    pub fn effective(&self) -> Rules {
        let mut r = self.clone();
        for (path, s) in &self.emergency {
            match Key::parse(path) {
                Some(Key::Query(id)) => {
                    let q = r.queries.entry(id).or_default();
                    if let Some(b) = s.blocked {
                        (q.blocked, q.message) = (b, if b { s.message.clone().or(q.message.take()) } else { None });
                    }
                }
                Some(Key::Quota(n)) => {
                    let q = match n {
                        Some(n) => r.user_quotas.entry(n).or_default(),
                        None => r.quota.get_or_insert_default(),
                    };
                    q.suspended = s.suspended.or(q.suspended);
                }
                _ => {}
            }
        }
        r
    }
    fn after(&self, changes: &[Change]) -> Rules {
        let mut r = self.clone();
        changes.iter().for_each(|c| c.apply(&mut r, &mut Default::default(), 0));
        r
    }
}

/// Somebody else has changed the rules, or they belong to somebody else: HTTP status 409 or 412.
#[derive(Debug)]
pub struct Refused {
    pub status: u16,
    pub why: String,
    /// Each with its owner, if it has one.
    pub conflicts: Vec<(String, Option<String>)>,
}
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.why)
    }
}
impl std::error::Error for Refused {}
fn refuse<T>(status: u16, why: String) -> Result<T> {
    Err(Refused { status, why, conflicts: vec![] }.into())
}

/// How rules may be changed.
#[derive(Clone, Copy, Debug, Default)]
pub struct How {
    /// Also those of an owner.
    pub force: bool,
    /// Only if this is still the version.
    pub version: Option<u64>,
    /// Live changes are not wanted here.
    pub deny: bool,
}
impl How {
    fn current(&self, version: u64) -> Result<()> {
        match self.version {
            Some(v) if v != version => {
                refuse(412, format!("the rules have changed: they have version {version} now, not {v}"))
            }
            _ => Ok(()),
        }
    }
    fn may(&self, owner: Option<&String>) -> Result<()> {
        if self.deny {
            let why = "rules cannot be changed live here (admin.live_rules = \"deny\"), only `suspended` of a server \
                       group or user and `blocked` of a query";
            return refuse(403, why.into());
        }
        match owner {
            Some(o) if !self.force => refuse(
                409,
                format!(
                    "This rule is managed by `{o}`. Change it there, or use --force; then it lasts until the next \
                     synchronization."
                ),
            ),
            _ => Ok(()),
        }
    }
}

/// What to change, and how the rule was and is now, as it counts.
pub type Edit = (Vec<Change>, Value, Value);
fn edit(stored: &Rules, key: &Key, changes: Vec<Change>) -> Edit {
    let (was, now) = (key.get(&stored.effective()), key.get(&stored.after(&changes).effective()));
    (changes, json!(was), json!(now))
}

/// Somebody changes some fields of a rule; null takes one back. `note`: for a new rule of a query.
pub fn patch(
    r: &Rules,
    version: u64,
    how: How,
    key: &Key,
    new: &Map<String, Value>,
    note: &Option<String>,
) -> Result<Edit> {
    how.current(version)?;
    let (path, mut new, mut out) = (key.path(), new.clone(), vec![]);
    let (owner, rule) = (r.owners.get(&path), key.get(r));
    let has = key.emergencies().iter().any(|e| new.contains_key(*e));
    if has && (owner.is_some() || how.deny) {
        // The rule is not touched, so that it comes back as it was.
        let mut s = serde_json::to_value(r.emergency.get(&path).cloned().unwrap_or_default())?;
        for e in key.emergencies() {
            let Some(v) = new.remove(*e) else { continue };
            // "Not blocked" is only worth remembering if the rule says "blocked".
            let same = v == Value::Bool(false) && rule.as_ref().is_none_or(|r| r[*e] != Value::Bool(true));
            s[*e] = if same { Value::Null } else { v };
        }
        let s: Stop = serde_json::from_value(s)?;
        ensure!(s.message.is_none() || s.blocked == Some(true), "a message needs blocked = true");
        out.push(Change::Stop(path.clone(), Some(s).filter(|s| *s != Stop::default())));
    } else if has && r.emergency.contains_key(&path) {
        out.push(Change::Stop(path.clone(), None));
    }
    if !new.is_empty() {
        how.may(owner)?;
        let mut v = rule.unwrap_or(json!({}));
        let m = v.as_object_mut().unwrap();
        for (k, x) in new {
            match x {
                Value::Null => drop(m.remove(&k)),
                x => drop(m.insert(k, x)),
            }
        }
        if let (Key::Query(_), Some(n)) = (key, note) {
            m.entry("note").or_insert(json!(n));
        }
        out.push(key.set(Some(v))?);
    }
    Ok(edit(r, key, out))
}

/// Somebody sets a whole rule, or removes it.
pub fn put(r: &Rules, version: u64, how: How, key: &Key, rule: Option<Value>) -> Result<Edit> {
    how.current(version)?;
    let (path, mut out) = (key.path(), vec![]);
    let owner = r.owners.get(&path);
    let stop = r.emergency.contains_key(&path);
    // Only stopped in an emergency: that can always be taken back.
    if !(rule.is_none() && stop && owner.is_none() && key.get(r).is_none()) {
        how.may(owner)?;
        if rule.is_none() && owner.is_some() {
            out.push(Change::Owner(path.clone(), None));
        }
        out.push(key.set(rule)?);
    }
    if stop {
        out.push(Change::Stop(path, None));
    }
    Ok(edit(r, key, out))
}

/// The rules of an owner, all of them: others that it has are removed. Nothing is changed that has no or another owner.
pub fn replace(
    r: &Rules,
    version: u64,
    how: How,
    owner: &str,
    want: &[Change],
    take_over: bool,
) -> Result<Vec<Change>> {
    how.current(version)?;
    let (mut out, mut conflicts, mut kept) = (vec![], vec![], BTreeSet::new());
    for c in want {
        let Some(key) = Key::of(c) else { bail!("not a rule") };
        let path = key.path();
        kept.insert(path.clone());
        match r.owners.get(&path) {
            Some(o) if o == owner => {}
            Some(o) => {
                conflicts.push((path, Some(o.clone())));
                continue;
            }
            None => {
                // What was only stopped in an emergency is no rule that somebody would miss. It stays stopped.
                let mut old = key.get(r).unwrap_or(json!({}));
                let m = old.as_object_mut().unwrap();
                let stop: Map<_, _> = key.emergencies().iter().filter_map(|e| m.remove_entry(*e)).collect();
                m.remove("note");
                if !m.is_empty() && !take_over {
                    conflicts.push((path, None));
                    continue;
                }
                if !stop.is_empty() && !r.emergency.contains_key(&path) {
                    out.push(Change::Stop(path.clone(), Some(serde_json::from_value(stop.into())?)));
                }
                out.push(Change::Owner(path, Some(owner.into())));
            }
        }
        if r.after(std::slice::from_ref(c)) != *r {
            out.push(c.clone());
        }
    }
    if !conflicts.is_empty() {
        let list = |(p, o): &(String, Option<String>)| match o {
            Some(o) => format!("{p} (of `{o}`)"),
            None => format!("{p} (set live)"),
        };
        let why = format!(
            "nothing was changed, because these rules are not yours: {}. To take those that were set live: take_over=true",
            conflicts.iter().map(list).collect::<Vec<_>>().join(", ")
        );
        return Err(Refused { status: 409, why, conflicts }.into());
    }
    for (path, _) in r.owners.iter().filter(|(p, o)| *o == owner && !kept.contains(*p)) {
        out.extend(Key::parse(path).map(|k| k.set(None)).transpose()?);
        out.push(Change::Owner(path.clone(), None));
    }
    Ok(out)
}

/// For the answer: which rules are different now.
pub fn differences(r: &Rules, changes: &[Change]) -> Value {
    let new = r.after(changes);
    let paths: BTreeSet<String> = changes.iter().filter_map(Key::of).map(|k| k.path()).collect();
    let one = |p: &String| {
        let k = Key::parse(p)?;
        Some(json!({ "rule": p, "was": k.get(r), "now": k.get(&new) }))
    };
    paths.iter().filter_map(one).collect()
}

/// An owner is a short text, such as "k8s:shop/rules".
pub fn check_owner(o: &str) -> Result<()> {
    ensure!(
        !o.trim().is_empty() && o.len() <= 200 && !o.chars().any(|c| c.is_control() || c == '`'),
        "owner: 1 to 200 characters, without line breaks and `"
    );
    Ok(())
}

pub type Owners = BTreeMap<String, String>;
pub type Stops = BTreeMap<String, Stop>;

#[cfg(test)]
mod tests {
    use super::*;

    fn rules(t: &str) -> Rules {
        toml::from_str(t).unwrap()
    }
    fn fields(v: Value) -> Map<String, Value> {
        v.as_object().unwrap().clone()
    }
    const Q: &str = "0123456789abcdef";

    #[test]
    fn owners_and_others() {
        let mut r = rules("tables = { 'a.live' = { ttl = '1s' } }");
        let mine = |t: &str| rules(t).changes().collect::<Vec<_>>();
        let sync = |r: &Rules, owner: &str, t: &str, over| replace(r, 1, How::default(), owner, &mine(t), over);
        let one = "tables = { 'a.b' = { ttl = '5s' } }\nquota = { request_units = 7 }";
        let c = sync(&r, "git", one, false).unwrap();
        r = r.after(&c);
        assert_eq!(r.owners.keys().collect::<Vec<_>>(), ["quota", "tables/a.b"]);
        assert!(sync(&r, "git", one, false).unwrap().is_empty(), "nothing to do the second time");
        // Neither of another owner nor of nobody.
        let e = sync(&r, "git2", "tables = { 'a.b' = { ttl = '5s' }, 'a.live' = { ttl = '2s' } }", false).unwrap_err();
        let e = e.downcast::<Refused>().unwrap();
        assert_eq!(e.conflicts, [("tables/a.b".into(), Some("git".into())), ("tables/a.live".into(), None)]);
        assert!(sync(&r, "git2", "tables = { 'a.b' = { ttl = '5s' } }", true).is_err());
        let over = r.after(&sync(&r, "git2", "tables = { 'a.live' = { ttl = '2s' } }", true).unwrap());
        assert_eq!((over.tables["a.live"].ttl, over.owners["tables/a.live"].as_str()), (Some(2000), "git2"));
        // Live changes of an owned rule need force, and last until the next time.
        let k = Key::Table("a.b".into());
        let new = fields(json!({ "ttl": "9s" }));
        let e = patch(&r, 1, How::default(), &k, &new, &None).unwrap_err().to_string();
        assert!(e.starts_with("This rule is managed by `git`."), "{e}");
        let (c, was, now) = patch(&r, 1, How { force: true, ..Default::default() }, &k, &new, &None).unwrap();
        assert_eq!((&was["ttl"], &now["ttl"]), (&json!("5s"), &json!("9s")));
        let forced = r.after(&c);
        assert_eq!(forced.after(&sync(&forced, "git", one, false).unwrap()), r);
        // What is missing is removed, and nothing else.
        let none = r.after(&sync(&r, "git", "", false).unwrap());
        assert_eq!(none, rules("tables = { 'a.live' = { ttl = '1s' } }"));
        assert!(put(&r, 1, How::default(), &k, None).is_err());
        assert!(patch(&r, 2, How { version: Some(1), ..Default::default() }, &k, &new, &None).is_err());
    }

    #[test]
    fn emergencies_win() {
        let key = Key::Query(Q.into());
        let git = format!("queries = {{ '{Q}' = {{ ttl = '5s' }} }}");
        let want: Vec<_> = rules(&git).changes().collect();
        let sync = |r: &Rules| r.after(&replace(r, 1, How::default(), "git", &want, false).unwrap());
        let set = |r: &Rules, v: Value| r.after(&patch(r, 1, How::default(), &key, &fields(v), &None).unwrap().0);
        let r = sync(&Rules::default());
        let stopped = set(&r, json!({ "blocked": true, "message": "ask us" }));
        assert!(sync(&stopped) == stopped && stopped.queries == r.queries);
        let e = &stopped.effective().queries[Q];
        assert_eq!((e.blocked, e.message.as_deref(), e.ttl), (true, Some("ask us"), Some(5000)));
        assert_eq!(set(&stopped, json!({ "blocked": null, "message": null })), r);
        assert_eq!(set(&stopped, json!({ "blocked": false, "message": null })), r);
        // Stopped before there was an owned rule: that is no conflict, and it stays stopped.
        let first = set(&Rules::default(), json!({ "blocked": true }));
        assert!(first.emergency.is_empty() && first.queries[Q].blocked);
        let both = sync(&first);
        assert!(!both.queries[Q].blocked && both.effective().queries[Q].blocked);
        // Let in although Git says no.
        let no: Vec<_> = rules("quota = { suspended = true }").changes().collect();
        let r = Rules::default().after(&replace(&Rules::default(), 1, How::default(), "git", &no, false).unwrap());
        let q = Key::Quota(None);
        let c = patch(&r, 1, How::default(), &q, &fields(json!({ "suspended": false })), &None).unwrap().0;
        assert_eq!(r.after(&c).effective().quota.unwrap().suspended, Some(false));
        // Where nobody may change anything live, this works.
        let deny = How { deny: true, force: true, version: None };
        let (c, _, now) = patch(&Rules::default(), 1, deny, &key, &fields(json!({ "blocked": true })), &None).unwrap();
        assert!(now["blocked"] == true && matches!(c[..], [Change::Stop(..)]));
        let r = Rules::default().after(&c);
        assert_eq!(r.after(&put(&r, 1, deny, &key, None).unwrap().0), Rules::default());
        assert!(patch(&r, 1, deny, &key, &fields(json!({ "ttl": "5s" })), &None).is_err());
    }
}
