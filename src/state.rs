//! What programs want to know about this process: one document that always has the same form, with problems that have a
//! code. It is put together once per second, so that the answer never waits for a database or FoundationDB.

use crate::admin::{connections, role_of};
use crate::app::{App, Common};
use crate::config::Config;
use crate::shared::server::Me;
use crate::shared::{self, Peer};
use crate::stats::now_ms;
use crate::topology::Server;
use crate::usage::rfc3339;
use anyhow::{Context, Result};
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use rustls::pki_types::{CertificateDer, pem::PemObject};
use serde::Serialize;
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// Each keeps its meaning forever: alerts are made of them. All are in docs/running.md, which a test checks.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize)]
pub enum Code {
    NoPrimary,
    ServerUnreachable,
    MonitorLoginFailed,
    ChangesNotFollowed,
    ChangesLoginFailed,
    FoundationDBUnavailable,
    CacheNodeUnavailable,
    NoCacheNodes,
    ConfigInvalid,
    GroupInvalid,
    RestartNeeded,
    SecretUnreadable,
    CertificateExpiring,
    OtherWireVersion,
    MemoryShort,
}
impl Code {
    /// Those of a server group first.
    pub const ALL: [(Code, bool); 15] = [
        (Code::NoPrimary, true),
        (Code::ServerUnreachable, true),
        (Code::MonitorLoginFailed, true),
        (Code::ChangesNotFollowed, true),
        (Code::ChangesLoginFailed, true),
        (Code::FoundationDBUnavailable, false),
        (Code::CacheNodeUnavailable, false),
        (Code::NoCacheNodes, false),
        (Code::ConfigInvalid, false),
        // It may not be there.
        (Code::GroupInvalid, false),
        (Code::RestartNeeded, false),
        (Code::SecretUnreadable, false),
        (Code::CertificateExpiring, false),
        (Code::OtherWireVersion, false),
        (Code::MemoryShort, false),
    ];
    pub fn name(self) -> String {
        format!("{self:?}")
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Severity {
    /// Clients get errors.
    Error,
    /// It works, but not as it should, or not for long.
    Warning,
}

#[derive(Clone, Debug, Serialize)]
pub struct Problem {
    pub code: Code,
    severity: Severity,
    pub server_group: Option<String>,
    since: String,
    message: String,
    /// What it is about, if there can be several.
    #[serde(skip)]
    what: String,
}

/// Code, server group, and what it is about.
type Key = (Code, Option<String>, String);

/// From the files, which are not read each second.
#[derive(Default)]
struct Files {
    unreadable: Vec<(String, String)>,
    /// File, end of the validity in seconds since 1970, and whether it is time to do something.
    certificates: Vec<(String, i64, bool)>,
}

#[derive(Default)]
pub struct State {
    problems: ArcSwap<Vec<Problem>>,
    since: Mutex<HashMap<Key, u64>>,
    files: ArcSwap<Files>,
    /// Of FoundationDB.
    server: ArcSwap<Option<String>>,
}

impl State {
    pub fn problems(&self) -> Arc<Vec<Problem>> {
        self.problems.load_full()
    }
    /// Seconds left, by file.
    pub fn certificates(&self) -> Vec<(String, f64)> {
        let now = (now_ms() / 1000) as i64;
        self.files.load().certificates.iter().map(|(f, end, _)| (f.clone(), (end - now) as f64)).collect()
    }
    pub fn foundationdb(&self, common: &Common, available: bool) -> Value {
        json!({
            "configured": common.state.is_some(), "available": available,
            "client": crate::cache::fdb::client_version(), "server": **self.server.load(),
        })
    }
}

/// Keep it up to date for as long as the process runs. `node`: this process is only a cache node.
pub fn watch(common: &Arc<Common>, node: Option<Arc<Me>>) {
    let c = common.clone();
    tokio::spawn(async move {
        let mut i = 0u64;
        loop {
            if i.is_multiple_of(10) {
                let cfg = c.cfg.clone();
                if let Ok(f) = tokio::task::spawn_blocking(move || look_at(&cfg)).await {
                    c.about.files.store(Arc::new(f));
                }
                for a in c.groups.load().iter().filter(|a| !a.backend.servers.monitored()) {
                    retry(a);
                }
            }
            i += 1;
            refresh(&c, node.as_deref());
            crate::limit::busy();
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    });
    let Some(s) = common.state.clone() else { return };
    let c = common.clone();
    tokio::spawn(async move {
        loop {
            // It is a long text, and seldom changes.
            let r = s.server_version().await;
            let pause = if r.is_ok() { 60 } else { 5 };
            match r {
                Ok(v) => c.about.server.store(Arc::new(Some(v))),
                Err(e) => tracing::debug!("version of FoundationDB: {e:#}"),
            }
            tokio::time::sleep(Duration::from_secs(pause)).await;
        }
    });
}

/// Nobody may want to connect to a server that did not answer, so somebody has to find out whether it is back.
fn retry(a: &Arc<App>) {
    for s in a.backend.servers.servers.load().iter().filter(|s| s.away.lock().is_some()) {
        let (a, s) = (a.clone(), s.clone());
        tokio::spawn(async move {
            let _ = match a.postgresql() {
                true => crate::pgsql::login::connect(&a.backend, &s).await.map(drop),
                false => a.backend.probe(&s).await,
            };
        });
    }
}

fn look_at(cfg: &Config) -> Files {
    let mut f = Files::default();
    for (name, path) in crate::secrets::files(cfg) {
        if let Err(e) = std::fs::read_to_string(&path) {
            f.unreadable.push((name, format!("{path}: {e}")));
        }
    }
    let keys: Vec<_> = crate::reload::keys(cfg).into_iter().flatten().collect();
    // The library of FoundationDB looks there.
    let of_fdb = cfg.fdb.cluster_file.as_ref().and_then(|_| std::env::var("FDB_TLS_CERTIFICATE_FILE").ok());
    for path in crate::reload::files_of(cfg).into_iter().chain(of_fdb).filter(|p| !keys.contains(&p)) {
        if let Ok((from, to)) = validity(&path) {
            let left = to - (now_ms() / 1000) as i64;
            // Who renews certificates does it after two thirds of their time.
            f.certificates.push((path, to, left < ((to - from) / 6).min(14 * 86_400)));
        }
    }
    f.certificates.dedup();
    f
}

fn refresh(c: &Common, node: Option<&Me>) {
    let mut all: Vec<Problem> = vec![];
    let mut add = |code, severity, group: Option<&str>, what: &str, message: String| {
        all.push(Problem {
            code,
            severity,
            server_group: group.map(String::from),
            since: String::new(),
            message,
            what: what.into(),
        })
    };
    use Severity::*;
    let groups = c.groups.load();
    for a in groups.iter() {
        let g = Some(a.cfg.cluster.as_str());
        let t = &a.backend.servers;
        let view = t.now();
        let servers = t.servers.load();
        // The only server stays the primary while it is away. At the start, nobody has looked yet.
        let works = |p: &Arc<Server>| !t.monitored() || p.seen.load().facts.is_some();
        if !view.primary.as_ref().is_some_and(works) && servers.iter().all(|s| s.seen.load().at > 0) {
            let why = view.problem.clone().unwrap_or_else(|| "no server can be the primary".into());
            add(Code::NoPrimary, Error, g, "", why);
        }
        for s in servers.iter() {
            let seen = s.seen.load();
            let is_primary = view.primary.as_ref().is_some_and(|p| Arc::ptr_eq(p, s));
            let severity = if is_primary { Error } else { Warning };
            match &seen.error {
                Some(e) if seen.no_login => {
                    add(Code::MonitorLoginFailed, Warning, g, &s.address, format!("{}: {e}", s.address))
                }
                Some(e) => add(Code::ServerUnreachable, severity, g, &s.address, format!("{}: {e}", s.address)),
                None => {}
            }
            if let Some(e) = s.away.lock().as_ref().filter(|_| !t.monitored()) {
                add(Code::ServerUnreachable, Error, g, &s.address, e.clone());
            }
        }
        if a.changes.on() && !a.changes.working() && a.started + 5_000 < now_ms() {
            let b = a.changes.beat();
            let why = b.problem.unwrap_or_else(|| "no news from the proxy that reads the log".into());
            let code = if b.no_login { Code::ChangesLoginFailed } else { Code::ChangesNotFollowed };
            add(code, Warning, g, "", why);
        }
    }
    let answers = groups.iter().all(|a| a.state_answers.load(Relaxed));
    let answers = answers && node.is_none_or(|n| n.store.meters.state_answers.load(Relaxed) > 0);
    if c.state.is_some() && !answers {
        let what = "FoundationDB does not answer: rules and the list of cache nodes stay as they are";
        add(Code::FoundationDBUnavailable, Warning, None, "", what.into());
    }
    if let (Some(s), None) = (&c.cluster, node) {
        let nodes = s.all();
        for n in nodes.iter() {
            let name = n.record.name();
            if n.record.wire != shared::wire::VERSION {
                let message = format!(
                    "cache node {} speaks version {} of the protocol between proxies and cache nodes, and this proxy \
                     {}: they do not share results",
                    n.record.label(),
                    n.record.wire,
                    shared::wire::VERSION
                );
                add(Code::OtherWireVersion, Warning, None, name, message);
            } else if !n.up() && !n.leaving.load(Relaxed) {
                let message = format!("cache node {} does not answer", n.record.label());
                add(Code::CacheNodeUnavailable, Warning, None, name, message);
            }
        }
        if nodes.is_empty() {
            add(Code::NoCacheNodes, Warning, None, "", "there are no cache nodes, so results are not shared".into());
        }
    }
    if let Some(r) = c.reload.get().map(|r| r.status()) {
        if let Some(e) = r.error {
            add(Code::ConfigInvalid, Warning, None, "", e);
        }
        for w in r.errors.iter().filter(|_| c.cfg.skip_invalid_groups) {
            let Some(g) = w.server_group.as_deref() else { continue };
            let (severity, what) = match groups.iter().any(|a| a.cfg.cluster == g) {
                true => (Warning, "it goes on with the settings that it had"),
                false => (Error, "it does not run"),
            };
            add(Code::GroupInvalid, severity, Some(g), "", format!("{}; {what}", w.message.trim_end()));
        }
        if !r.restart_needed.is_empty() {
            let message = format!("these settings have changed and need a restart: {}", r.restart_needed.join(", "));
            add(Code::RestartNeeded, Warning, None, "", message);
        }
    }
    if let Some((message, full)) = crate::limit::problem() {
        add(Code::MemoryShort, if full { Error } else { Warning }, None, "", message);
    }
    let files = c.about.files.load();
    for (name, e) in &files.unreadable {
        add(Code::SecretUnreadable, Warning, None, name, format!("{name}: {e}; the last one that was read is in use"));
    }
    let now = (now_ms() / 1000) as i64;
    for (path, end, soon) in files.certificates.iter().filter(|c| c.2 || c.1 <= now) {
        let end_text = rfc3339(*end as u64 * 1000);
        let (severity, message) = match end <= &now {
            true => (Error, format!("{path} was valid until {end_text}")),
            false => (Warning, format!("{path} is valid until {end_text} only")),
        };
        debug_assert!(*soon || severity == Error);
        add(Code::CertificateExpiring, severity, None, path, message);
    }

    let mut since = c.about.since.lock();
    let key = |p: &Problem| (p.code, p.server_group.clone(), p.what.clone());
    let keys: std::collections::HashSet<_> = all.iter().map(key).collect();
    since.retain(|k, _| keys.contains(k));
    for p in &mut all {
        p.since = rfc3339(*since.entry(key(p)).or_insert_with(now_ms));
    }
    all.sort_by_key(|p| (p.severity != Error, p.since.clone()));
    c.about.problems.store(Arc::new(all));
}

fn own(n: &Me) -> Value {
    let (r, x, m) = (&n.record, n.store.stats(""), &n.store.meters);
    json!({
        "name": r.name(), "address": r.address, "available": true, "leaving": m.leaving.load(Relaxed) > 0,
        "settled": x.entries == 0 || x.settled >= r.joined + shared::LAG_MS,
        "bytes": x.bytes, "max_bytes": r.size,
    })
}
fn node_of(n: &Peer, all: &[Arc<Peer>]) -> Value {
    let x = n.stats.load();
    let last = all.iter().map(|p| p.record.joined).max().unwrap_or(0);
    json!({
        "name": n.record.name(), "address": n.record.address, "available": n.up(), "leaving": n.leaving.load(Relaxed),
        "settled": n.up() && (x.entries == 0 || x.settled >= last + shared::LAG_MS),
        "bytes": x.bytes, "max_bytes": n.record.size,
    })
}
fn group_of(a: &App) -> Value {
    let t = &a.backend.servers;
    let view = t.now();
    let server = |s: &Arc<Server>| {
        let seen = s.seen.load();
        // Without a monitor, it is taken for granted until a connection fails.
        let up = if t.monitored() { seen.facts.is_some() } else { s.away.lock().is_none() };
        let role = role_of(&view, s);
        let lag = match role {
            "primary" => Some(0),
            _ => seen.facts.as_ref().and_then(|f| f.lag_ms),
        };
        json!({ "address": s.address, "configured_as": s.named(), "up": up, "role": role, "lag_ms": lag })
    };
    json!({
        "name": a.cfg.cluster, "protocol": a.cfg.protocol,
        "suspended": a.quota.load().suspended == Some(true),
        "primary": view.primary.as_ref().map(|p| &p.address),
        "servers": t.servers.load().iter().map(server).collect::<Vec<_>>(),
        "changes": { "enabled": a.changes.on(), "followed": a.changes.working() },
        "rules": { "version": a.rules_version.load(Relaxed) },
    })
}

/// The document. Fields can be added, but none changes its meaning or goes as long as `format` is the same.
pub fn show(c: &Common, node: Option<&Me>) -> Value {
    let groups = c.groups.load();
    let sum = |f: fn(&crate::admin::Connections) -> u64| groups.iter().map(|a| f(&connections(a))).sum::<u64>();
    let all = c.cluster.as_ref().map(|s| s.all()).unwrap_or_default();
    let nodes = match node {
        Some(n) => vec![own(n)],
        None => all.iter().map(|n| node_of(n, &all)).collect(),
    };
    let problems = c.about.problems();
    json!({
        "format": 1,
        "name": c.name,
        "node": c.node,
        "role": if node.is_some() { "node" } else { "proxy" },
        "version": crate::version::VERSION,
        "tree": crate::version::TREE,
        "wire": shared::wire::VERSION,
        "started": rfc3339(c.started),
        "config": c.reload.get().map(|r| r.status().short()),
        "draining": c.ending.stopping(),
        "connections": {
            "open": c.open.load(Relaxed), "active": sum(|c| c.active), "in_transaction": sum(|c| c.in_transaction),
            "max": c.cfg.max_connections,
        },
        "load": load(c),
        "foundationdb": c.about.foundationdb(
            c,
            c.state.is_some() && !problems.iter().any(|p| p.code == Code::FoundationDBUnavailable),
        ),
        "cache_nodes": nodes,
        "server_groups": groups.iter().map(|a| group_of(a)).collect::<Vec<_>>(),
        "problems": *problems,
    })
}

/// How full this process is, from 0 to 1: the larger one of the processor time and the connections that it may use.
pub fn load(c: &Common) -> f64 {
    let connections = c.open.load(Relaxed) as f64 / c.cfg.max_connections.max(1) as f64;
    (crate::limit::busy().max(connections).min(1.0) * 1000.0).round() / 1000.0
}

/// From when until when the certificates in a file are valid, in seconds since 1970: the one that ends first.
fn validity(path: &str) -> Result<(i64, i64)> {
    let all = CertificateDer::pem_file_iter(path)?.map(|c| of(&c?)).collect::<Result<Vec<_>>>()?;
    all.into_iter().min_by_key(|v| v.1).context("no certificate")
}
/// (kind, content, rest) of the first value in DER.
fn der(b: &[u8]) -> Option<(u8, &[u8], &[u8])> {
    let (kind, first) = (*b.first()?, *b.get(1)? as usize);
    let (len, at) = match first {
        0..=0x7f => (first, 2),
        0x81..=0x84 => {
            let n = first & 0x7f;
            (b.get(2..2 + n)?.iter().fold(0, |a, x| a << 8 | *x as usize), 2 + n)
        }
        _ => return None,
    };
    Some((kind, b.get(at..at.checked_add(len)?)?, &b[at + len..]))
}
fn of(cert: &[u8]) -> Result<(i64, i64)> {
    let go = || {
        let mut rest = der(der(cert)?.1)?.1;
        // The version may be left out. Then: number, method of the signature, issuer.
        if rest.first() == Some(&0xa0) {
            rest = der(rest)?.2;
        }
        for _ in 0..3 {
            rest = der(rest)?.2;
        }
        let (k1, from, rest) = der(der(rest)?.1)?;
        let (k2, to, _) = der(rest)?;
        Some((time(k1, from)?, time(k2, to)?))
    };
    go().context("not understood")
}
/// "260102030405Z", or with four digits for the year.
fn time(kind: u8, t: &[u8]) -> Option<i64> {
    let t = std::str::from_utf8(t).ok()?.strip_suffix('Z')?;
    let (year, rest) = match kind {
        0x17 => {
            let y: i64 = t.get(..2)?.parse().ok()?;
            (if y < 50 { 2000 + y } else { 1900 + y }, t.get(2..)?)
        }
        _ => (t.get(..4)?.parse().ok()?, t.get(4..)?),
    };
    let n = |i: usize| rest.get(2 * i..2 * i + 2)?.parse::<i64>().ok();
    Some(crate::usage::days(year, n(0)?, n(1)?) * 86_400 + n(2)? * 3600 + n(3)? * 60 + n(4)?)
}

/// For tests and the documentation.
#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    #[test]
    fn codes_are_documented() {
        let text = include_str!("../docs/running.md");
        for (c, _) in Code::ALL {
            assert!(text.contains(&format!("| `{}` |", c.name())), "{} is missing", c.name());
        }
    }

    #[test]
    fn certificates() {
        let mut p = rcgen::CertificateParams::new(vec!["x".into()]).unwrap();
        p.not_before = rcgen::date_time_ymd(2026, 2, 28);
        p.not_after = rcgen::date_time_ymd(2051, 3, 1);
        let c = p.self_signed(&rcgen::KeyPair::generate().unwrap()).unwrap();
        let (from, to) = of(c.der()).unwrap();
        assert_eq!(
            (rfc3339(from as u64 * 1000), rfc3339(to as u64 * 1000)),
            ("2026-02-28T00:00:00Z".into(), "2051-03-01T00:00:00Z".into())
        );
        for i in 0..c.der().len() {
            let _ = of(&c.der()[..i]);
        }
    }

    #[test]
    fn groups_come_first() {
        let first: BTreeMap<bool, usize> = Code::ALL.iter().enumerate().map(|(i, c)| (!c.1, i)).collect();
        assert!(first[&false] < first[&true]);
    }
}
