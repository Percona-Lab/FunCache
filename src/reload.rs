//! A changed configuration, without ending connections: everything is checked and made first, and only if all of that
//! works, it is used. Certificates are used as soon as their files change.

use crate::app::{App, Common, Made};
use crate::config::{Config, Protocol};
use crate::https;
use crate::mirror::Mirror;
use crate::mysql::backend::Backend;
use crate::mysql::session::Port;
use crate::mysql::tls::{self, Acceptor, acceptor};
use crate::net::Listener;
use crate::stats::now_ms;
use crate::{app, memory, mongo, mysql, pgsql, stats};
use anyhow::{Context, Result, ensure};
use arc_swap::ArcSwap;
use parking_lot::Mutex;
use serde::Serialize;
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;
use tokio::task::JoinHandle;

/// How often to look whether files with certificates have changed.
const LOOK: Duration = Duration::from_secs(2);

/// What the command line says instead of the file.
#[derive(Clone, Default)]
pub struct Given {
    pub name: Option<String>,
    pub node_name: Option<String>,
    pub node_address: Option<String>,
}

/// The configuration file, as it was read.
pub struct File {
    path: String,
    given: Given,
    text: String,
    hash: String,
}
impl File {
    pub fn read(path: &str, given: &Given) -> Result<Self> {
        let text = std::fs::read_to_string(path).with_context(|| format!("reading {path}"))?;
        let hash = Sha256::digest(&text).iter().map(|b| format!("{b:02x}")).collect();
        Ok(File { path: path.into(), given: given.clone(), text, hash })
    }
    pub fn parse(&self) -> Result<Config> {
        Config::parse(&self.path, &self.text, |c| {
            let g = self.given.clone();
            c.name = g.name.or(c.name.take());
            c.node.name = g.node_name.or(c.node.name.take());
            c.node.address = g.node_address.or(c.node.address.take());
        })
    }
}

/// Can FunCache start with this file? Opens no port and connects to nothing.
pub fn check(path: &str) -> Result<()> {
    let cfg = File::read(path, &Default::default())?.parse()?;
    acceptor(&cfg.tls, None).context("tls")?;
    tls::https(&cfg.admin.tls).context("admin.tls")?;
    tls::https(&cfg.health.tls).context("health.tls")?;
    for g in cfg.groups() {
        let in_group = || format!("group {}", g.cluster);
        Backend::check(&g.backend).with_context(in_group)?;
        Mirror::check(&g.mirror).with_context(in_group)?;
    }
    Ok(())
}

/// What became of the file.
#[derive(Clone, Default, Serialize)]
pub struct Status {
    file: Option<String>,
    /// SHA-256 of the file that is in use, and of the one that was read last.
    applied: Option<String>,
    seen: Option<String>,
    applied_at: u64,
    /// Why the last one is not in use.
    pub error: Option<String>,
    error_since: Option<u64>,
    /// Settings with a new value that only count at the start.
    pub restart_needed: Vec<String>,
}

impl Status {
    /// For programs.
    pub fn short(&self) -> serde_json::Value {
        let sha = |h: &Option<String>| h.as_ref().map(|h| format!("sha256:{h}"));
        serde_json::json!({
            "applied": sha(&self.applied), "seen": sha(&self.seen), "error": self.error,
            "restart_needed": self.restart_needed,
        })
    }
}

/// An open port. Who belongs to it can change.
struct Open {
    port: Arc<ArcSwap<Port>>,
    task: JoinHandle<()>,
}

pub struct Reloader {
    /// As it is in the file; the one in use may be a copy.
    cluster_file: Option<String>,
    given: Given,
    /// Only a cache node: nothing there can change while it runs.
    node: bool,
    status: Mutex<Status>,
    /// Files with certificates, and a hash of what was in them.
    files: Mutex<HashMap<String, Option<blake3::Hash>>>,
    /// Of the port for health checks.
    health: https::Current,
    /// One change after another.
    ports: tokio::sync::Mutex<BTreeMap<String, Open>>,
}

type Acceptors = (Option<Arc<Acceptor>>, Option<Arc<Acceptor>>);
fn acceptors(c: &Config) -> Result<Acceptors> {
    Ok((acceptor(&c.tls, None)?.map(Arc::new), acceptor(&c.tls, Some("postgresql"))?.map(Arc::new)))
}
fn text(x: &impl std::fmt::Debug) -> String {
    format!("{x:?}")
}
fn hash_of(path: &str) -> Option<blake3::Hash> {
    std::fs::read(path).ok().map(|t| blake3::hash(&t))
}
/// The files with certificates that are named there.
pub fn files_of(c: &Config) -> Vec<String> {
    let groups = c.groups();
    let cas = groups.iter().flat_map(|g| [&g.backend.ca, &g.mirror.ca]);
    let https = [&c.admin.tls.cert, &c.health.tls.cert];
    [&c.tls.cert].into_iter().chain(https).chain(keys(c)).chain(cas).flatten().cloned().collect()
}
pub fn keys(c: &Config) -> [&Option<String>; 3] {
    [&c.tls.key, &c.admin.tls.key, &c.health.tls.key]
}

/// Which groups can be reached where.
fn ports_of(groups: &[Arc<App>], cfgs: &[Config]) -> BTreeMap<String, Port> {
    let mut on: BTreeMap<String, Port> = Default::default();
    for (app, cfg) in groups.iter().zip(cfgs) {
        for (addr, reads) in cfg.ports() {
            on.entry(addr.into()).or_insert(Port { groups: vec![], reads }).groups.push(app.clone());
        }
    }
    on
}

/// What is ready to be used, or to be given up.
#[derive(Default)]
struct New {
    groups: Vec<Arc<App>>,
    mirrors: Vec<Arc<Mirror>>,
}
impl New {
    async fn give_up(self) {
        self.mirrors.iter().for_each(|m| m.retire());
        for g in &self.groups {
            g.remove().await;
        }
    }
}

impl Reloader {
    /// Before the files are used for the first time, so that no change is missed.
    pub fn new(cfg: &Config, file: Option<File>, node: bool, health: https::Current) -> Arc<Self> {
        let hash = file.as_ref().map(|f| f.hash.clone());
        let given = file.as_ref().map(|f| f.given.clone()).unwrap_or_default();
        let status = Status {
            file: file.map(|f| f.path),
            applied: hash.clone(),
            seen: hash,
            applied_at: now_ms(),
            ..Default::default()
        };
        Arc::new(Reloader {
            cluster_file: cfg.fdb.cluster_file.clone(),
            given,
            node,
            health,
            status: Mutex::new(status),
            files: Mutex::new(files_of(cfg).into_iter().map(|f| (f.clone(), hash_of(&f))).collect()),
            ports: Default::default(),
        })
    }

    pub fn status(&self) -> Status {
        self.status.lock().clone()
    }

    /// For the first time.
    pub async fn start(self: &Arc<Self>, common: &Arc<Common>) -> Result<()> {
        let cfgs = common.cfg.groups();
        let mut groups = vec![];
        for g in &cfgs {
            groups.push(make(common, g).await?);
        }
        let mut ports = self.ports.lock().await;
        let mut bound = vec![];
        for (addr, port) in ports_of(&groups, &cfgs) {
            bound.push((bind(common, &addr).await?, addr, port));
        }
        groups.iter().for_each(begin);
        for (l, addr, port) in bound {
            ports.insert(addr, open(l, port));
        }
        common.groups.store(Arc::new(groups));
        tokio::spawn(self.clone().look(common.clone()));
        Ok(())
    }

    /// For a cache node: see whether the file changes.
    pub fn start_node(self: &Arc<Self>, common: &Arc<Common>) {
        tokio::spawn(self.clone().look(common.clone()));
    }

    /// At the end: nothing changes any more. Returns what accepts connections.
    pub async fn ports(&self) -> Vec<JoinHandle<()>> {
        std::mem::take(&mut *self.ports.lock().await).into_values().map(|o| o.task).collect()
    }

    /// Read the file again. If anything is wrong with it, nothing changes.
    pub async fn reload(&self, common: &Arc<Common>) -> Result<()> {
        let mut ports = self.ports.lock().await;
        ensure!(!common.ending.stopping(), "FunCache stops");
        let path = self.status.lock().file.clone().context("FunCache was started without a configuration file")?;
        let file = File::read(&path, &self.given);
        if let Ok(f) = &file {
            self.status.lock().seen = Some(f.hash.clone());
        }
        let r = match file {
            Ok(f) => self.replace(common, &mut ports, &f).await.map(|differ| (f.hash, differ)),
            Err(e) => Err(e),
        };
        let mut s = self.status.lock();
        match r {
            Ok((hash, differ)) => {
                if differ.is_empty() {
                    tracing::info!("the configuration in {path} is in use");
                } else {
                    tracing::warn!(
                        "the configuration in {path} is in use, except for these settings, which need a restart: {}",
                        differ.join(", ")
                    );
                }
                *s = Status {
                    file: Some(path),
                    applied: Some(hash.clone()),
                    seen: Some(hash),
                    applied_at: now_ms(),
                    error: None,
                    error_since: None,
                    restart_needed: differ,
                };
                Ok(())
            }
            Err(e) => {
                let t = format!("{e:#}");
                tracing::error!("the changed configuration is not used: {t}");
                s.error_since = s.error_since.or(Some(now_ms()));
                s.error = Some(t);
                Err(e)
            }
        }
    }

    async fn replace(
        &self,
        common: &Arc<Common>,
        ports: &mut BTreeMap<String, Open>,
        file: &File,
    ) -> Result<Vec<String>> {
        let mut cfg = file.parse()?;
        if cfg.fdb.cluster_file == self.cluster_file {
            cfg.fdb.cluster_file = common.cfg.fdb.cluster_file.clone();
        }
        let mut differ = cfg.keep(&common.cfg);
        if self.node {
            return Ok(differ);
        }
        cfg.check().with_context(|| format!("without a restart, which {} would need", differ.join(", ")))?;
        let named = !cfg.group.is_empty();
        let old = common.groups.load_full();
        let of = |name: &str| old.iter().find(|a| a.cfg.cluster == name);
        let mut cfgs = cfg.groups();
        for g in &mut cfgs {
            let Some(a) = of(&g.cluster) else { continue };
            let name = |s: &str| if named { format!("group.{}.{s}", g.cluster) } else { s.into() };
            if text(&g.policy) != text(&a.cfg.policy) {
                differ.push(name("policy.file"));
            }
            if g.protocol != a.cfg.protocol {
                // The rest was written for the other protocol.
                differ.push(name("protocol"));
                *g = a.cfg.clone();
            }
            g.policy = a.cfg.policy.clone();
        }

        // Make everything that can fail.
        let files: HashMap<_, _> = files_of(&cfg).into_iter().map(|f| (f.clone(), hash_of(&f))).collect();
        let changed =
            |f: &Option<String>| f.as_ref().is_some_and(|f| files.get(f).map(Some) != Some(self.files.lock().get(f)));
        let tls = text(&cfg.tls) != text(&common.cfg.tls) || changed(&cfg.tls.cert) || changed(&cfg.tls.key);
        let tls = tls.then(|| acceptors(&cfg)).transpose().context("tls")?;
        let admin = tls::https(&cfg.admin.tls).context("admin.tls")?;
        let mut new = New::default();
        let all = self.prepare(common, &old, &cfgs, &mut new, ports).await;
        let (made, bound) = match all {
            Ok(x) => x,
            Err(e) => {
                new.give_up().await;
                return Err(e);
            }
        };

        // From here on, nothing fails.
        if let Some((my, pg)) = tls {
            common.tls.store(my);
            common.pg_tls.store(pg);
        }
        common.admin_tls.store(admin);
        *self.files.lock() = files;
        if let Some(c) = &common.cluster {
            c.timeout.set(cfg.shared.timeout.get());
        }
        memory::collect_at_most(cfg.cache.local_size.0);
        common.cfg.set(cfg);
        common.resize();
        let mut groups = vec![];
        for (g, made) in cfgs.iter().zip(made) {
            match (of(&g.cluster), made) {
                (Some(a), Some(made)) => {
                    tracing::info!("server group {}: other settings", g.cluster);
                    crate::log::of_group(&g.cluster, a.apply(g.clone(), made)).await;
                    groups.push(a.clone());
                }
                (Some(a), None) => groups.push(a.clone()),
                (None, _) => groups.extend(new.groups.iter().find(|a| a.cfg.cluster == g.cluster).cloned()),
            }
        }
        new.groups.iter().for_each(begin);
        let mut on = ports_of(&groups, &cfgs);
        ports.retain(|addr, o| match on.remove(addr) {
            Some(p) => {
                o.port.store(Arc::new(p));
                true
            }
            None => {
                tracing::info!("no new connections on {addr} any more");
                o.task.abort();
                false
            }
        });
        for (l, addr) in bound {
            if let Some(p) = on.remove(&addr) {
                ports.insert(addr, open(l, p));
            }
        }
        for a in old.iter().filter(|a| !groups.iter().any(|g| Arc::ptr_eq(a, g))) {
            let a = a.clone();
            a.gone.send_replace(true);
            tracing::info!("server group {} ends with its {} sessions", a.cfg.cluster, a.conn_ids.len());
            tokio::spawn(async move {
                crate::drain::group(&a).await;
                a.remove().await;
                tracing::info!("server group {} has ended", a.cfg.cluster);
            });
        }
        common.groups.store(Arc::new(groups));
        Ok(differ)
    }

    /// For each group that changes, what it needs; and the ports that are new.
    async fn prepare(
        &self,
        common: &Arc<Common>,
        old: &[Arc<App>],
        cfgs: &[Config],
        new: &mut New,
        ports: &BTreeMap<String, Open>,
    ) -> Result<(Vec<Option<Made>>, Vec<(Listener, String)>)> {
        let mut made = vec![];
        for g in cfgs {
            let Some(a) = old.iter().find(|a| a.cfg.cluster == g.cluster) else {
                made.push(None);
                continue;
            };
            if text(g) == text(&*a.cfg) {
                made.push(None);
                continue;
            }
            let in_group = || format!("group {}", g.cluster);
            let tls = Backend::check(&g.backend).with_context(in_group)?;
            let other = match &*a.mirror.load() {
                Some(m) => m.replaced_by(&g.mirror),
                None => !g.mirror.address.0.is_empty(),
            };
            let mirror = other.then(|| Mirror::new(g, &a.backend)).transpose().with_context(in_group)?;
            new.mirrors.extend(mirror.iter().flatten().cloned());
            made.push(Some(Made { tls, mirror }));
        }
        let mut bound = vec![];
        for addr in cfgs.iter().flat_map(|g| g.ports()).map(|p| p.0) {
            if !ports.contains_key(addr) && !bound.iter().any(|b: &(Listener, String)| b.1 == addr) {
                bound.push((bind(common, addr).await?, addr.to_string()));
            }
        }
        // Last, since they already take a part of the memory.
        for g in cfgs.iter().filter(|g| !old.iter().any(|a| a.cfg.cluster == g.cluster)) {
            new.groups.push(make(common, g).await?);
        }
        Ok((made, bound))
    }

    /// Files with certificates change without a signal, as those with passwords.
    async fn look(self: Arc<Self>, common: Arc<Common>) {
        let mut last = tokio::time::Instant::now();
        loop {
            let every = common.cfg.reload_interval.get();
            tokio::time::sleep(if every.is_zero() { LOOK } else { every.min(LOOK) }).await;
            if !every.is_zero() && last.elapsed() >= every {
                last = tokio::time::Instant::now();
                let s = self.status();
                let now = s.file.and_then(|f| File::read(&f, &self.given).ok());
                if now.is_some_and(|f| Some(f.hash) != s.seen) {
                    let _ = self.reload(&common).await;
                }
            }
            let _one = self.ports.lock().await;
            self.certificates(&common);
        }
    }
    fn certificates(&self, common: &Arc<Common>) {
        let before = self.files.lock().clone();
        // A file that is away for a moment is being replaced.
        let now = before.keys().filter_map(|f| Some((f.clone(), hash_of(f)?)));
        let changed: HashMap<_, _> = now.filter(|(f, h)| before[f].as_ref() != Some(h)).collect();
        if changed.is_empty() {
            return;
        }
        let has = |f: &Option<String>| f.as_ref().is_some_and(|f| changed.contains_key(f));
        let told = |what: &str, r: Result<()>| match r {
            Ok(()) => tracing::info!("{what}: new connections use the changed certificate"),
            Err(e) => tracing::warn!("{what}: the changed certificate is not used: {e:#}"),
        };
        let c = &common.cfg;
        if has(&c.tls.cert) || has(&c.tls.key) {
            told(
                "tls",
                acceptors(c).map(|(my, pg)| {
                    common.tls.store(my);
                    common.pg_tls.store(pg);
                }),
            );
        }
        for (what, t, now) in
            [("admin.tls", &c.admin.tls, &common.admin_tls), ("health.tls", &c.health.tls, &self.health)]
        {
            if has(&t.cert) || has(&t.key) {
                told(what, tls::https(t).map(|a| now.store(a)));
            }
        }
        for a in common.groups.load().iter() {
            if has(&a.cfg.backend.ca) {
                told(&format!("{}: backend.ca", a.cfg.cluster), a.backend.read_ca());
            }
            if let Some(m) = a.mirror.load().as_ref().filter(|_| has(&a.cfg.mirror.ca)) {
                told(&format!("{}: mirror.ca", a.cfg.cluster), m.read_ca());
            }
        }
        // Also if it does not work: say it once, and try again when one of them changes, such as the key.
        self.files.lock().extend(changed.into_iter().map(|(f, h)| (f, Some(h))));
    }
}

async fn make(common: &Arc<Common>, g: &Config) -> Result<Arc<App>> {
    let app = Arc::new(App::new(common, g.clone()).with_context(|| format!("server group {}", g.cluster))?);
    if let Err(e) = app.load_rules().await {
        common.set_part(&g.cluster, None);
        return Err(e.context(format!("server group {}", g.cluster)));
    }
    Ok(app)
}

/// What a group does by itself.
fn begin(app: &Arc<App>) {
    app::start_tasks(app);
    // With monitoring, that finds out more.
    if app.cfg.protocol == Protocol::Mysql && !app.backend.servers.monitored() {
        let a = app.clone();
        app.spawn("look", async move {
            let r = match a.backend.servers.primary(Default::default()).await {
                Ok(s) => a.backend.info(&s).await.map(drop),
                Err(e) => Err(e),
            };
            if let Err(e) = r {
                tracing::warn!("{e:#}; will keep trying");
            }
        });
    }
    let reads = app.cfg.reads.listen.0.iter().map(|l| format!(", reads on {l}")).collect::<String>();
    let what = match app.cfg.protocol {
        Protocol::Mysql => "MySQL",
        Protocol::Postgresql => "PostgreSQL (experimental)",
        Protocol::Mongodb => "MongoDB (experimental)",
    };
    tracing::info!("server group {}: {what} on {}{reads}", app.cfg.cluster, app.cfg.listen);
}

async fn bind(common: &Common, addr: &str) -> Result<Listener> {
    Listener::bind(addr, common.cfg.socket_mode()?).await.with_context(|| format!("listening on {addr}"))
}
fn open(l: Listener, port: Port) -> Open {
    let port = Arc::new(ArcSwap::from_pointee(port));
    Open { port: port.clone(), task: tokio::spawn(accept(l, port)) }
}

async fn accept(l: Listener, port: Arc<ArcSwap<Port>>) {
    loop {
        match l.accept().await {
            Ok((s, peer)) => {
                let port = port.load_full();
                let common = port.groups[0].common.clone();
                stats::inc(&common.open);
                // With several groups, the login tells which.
                let group = if let [one] = &port.groups[..] { one.cfg.cluster.clone() } else { String::new() };
                let session = async move {
                    // Counts down even if the session panics.
                    struct Open(Arc<Common>);
                    impl Drop for Open {
                        fn drop(&mut self) {
                            self.0.open.fetch_sub(1, Relaxed);
                        }
                    }
                    let _open = Open(common);
                    match port.groups[0].cfg.protocol {
                        Protocol::Mysql => mysql::session::serve(port, s, peer).await,
                        Protocol::Postgresql => pgsql::session::serve(port, s, peer).await,
                        Protocol::Mongodb => mongo::session::serve(port, s, peer).await,
                    }
                };
                tokio::spawn(crate::log::of_group(&group, session));
            }
            Err(e) => {
                // Typically out of file descriptors.
                tracing::warn!("accept: {e}");
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        }
    }
}
