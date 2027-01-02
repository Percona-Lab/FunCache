//! The servers of a group: which one is the primary, which replicas can be read, and how far they are behind.
//!
//! The monitoring user only looks. Nothing here changes a server; failover is somebody else's job.

use crate::config::{Addresses, Config, Monitor, Protocol, Writer};
use crate::live::Live;
use crate::log_in;
use crate::mongo;
use crate::mysql::backend::{BackConn, Backend, ServerInfo, rows};
use crate::names;
use crate::pgsql::{auth, topology as pg};
use crate::stats::now_ms;
use crate::writer::{self, Agreed, Choice};
use anyhow::{Context, Result};
use arc_swap::{ArcSwap, ArcSwapOption};
use parking_lot::Mutex;
use rustls::pki_types::ServerName;
use serde::Serialize;
use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use std::time::Duration;
use tokio::sync::watch;
use tokio::task::AbortHandle;

type Row = HashMap<String, Option<String>>;

pub struct Server {
    pub address: String,
    /// The address in the configuration whose name leads here, among others.
    pub origin: Option<String>,
    /// Named in the configuration, as opposed to found.
    configured: AtomicBool,
    /// For TLS.
    pub name: Option<ServerName<'static>>,
    pub info: ArcSwapOption<ServerInfo>,
    pub seen: ArcSwap<Seen>,
    pub sessions: AtomicU64,
    pub connects: AtomicU64,
    /// Why the last connection could not be opened.
    pub away: Mutex<Option<String>>,
    /// Connections of any kind, and those with a command running now.
    pub open: AtomicU64,
    pub active: AtomicU64,
    /// Was writable on its own while another server was the primary: a former primary, or a server that does not
    /// belong here. It has not been promoted.
    stray: AtomicBool,
}

/// The last look at a server.
#[derive(Clone, Debug, Default, Serialize)]
pub struct Seen {
    pub at: u64,
    pub facts: Option<Facts>,
    pub error: Option<String>,
    /// Since when it does not answer.
    pub down_since: u64,
    /// It answers, but does not let the monitor in.
    #[serde(skip)]
    pub no_login: bool,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Facts {
    /// Tells whether two addresses lead to the same server.
    pub id: String,
    pub server_id: String,
    pub read_only: bool,
    /// Replicates from this server: its id or server_id, and its address.
    pub source: Option<Source>,
    /// Group Replication: state and role of this server.
    pub member: Option<(String, String)>,
    /// PostgreSQL and MongoDB: which cluster, and how far.
    pub wal: Option<pg::Wal>,
    /// MongoDB: a `mongos`.
    #[serde(skip)]
    pub router: bool,
    /// Galera: ready to be used.
    pub galera: Option<bool>,
    /// None = unknown or not replicating at the moment.
    pub lag_ms: Option<u64>,
    /// Addresses of other servers, with their id if known.
    #[serde(skip)]
    pub peers: Vec<(String, Option<String>)>,
}

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Source {
    pub address: String,
    pub id: String,
    pub server_id: String,
    /// Both threads are running.
    pub running: bool,
}

/// Where sessions go.
#[derive(Clone, Default)]
pub struct View {
    pub kind: &'static str,
    pub primary: Option<Arc<Server>>,
    pub reads: Vec<Arc<Server>>,
    /// Why there is no primary, or something else that needs attention.
    pub problem: Option<String>,
    /// Who has chosen it.
    pub by: &'static str,
}

/// The settings that are needed here.
struct Settings {
    addresses: Addresses,
    monitor: Monitor,
    reader: Option<crate::secrets::Login>,
    max_lag: u64,
    writer: Writer,
}
impl Settings {
    fn of(cfg: &Config) -> Self {
        Settings {
            addresses: cfg.backend.address.clone(),
            monitor: cfg.monitor.clone(),
            reader: cfg.invalidation.enabled.then(|| cfg.invalidation_account("")),
            max_lag: cfg.reads.max_lag.0,
            writer: cfg.backend.writer,
        }
    }
}

pub struct Topology {
    cfg: Live<Settings>,
    /// Who asks which server.
    watchers: Mutex<Vec<(Arc<Server>, AbortHandle)>>,
    /// Looks for the addresses behind names, and what it has found.
    finder: Mutex<Option<AbortHandle>>,
    behind: Mutex<HashMap<String, Vec<String>>>,
    pub servers: ArcSwap<Vec<Arc<Server>>>,
    pub view: watch::Sender<Arc<View>>,
    /// The last primary, also while there is none.
    last: Mutex<Option<Arc<Server>>>,
    /// Other addresses of servers that we know already.
    twins: Mutex<HashSet<String>>,
    protocol: Protocol,
    /// PostgreSQL and MongoDB: the cluster and its highest timeline so far.
    top: Mutex<Option<pg::Wal>>,
    /// The same: when the primary had written how much WAL.
    past: Mutex<(String, VecDeque<(u64, u64)>)>,
    /// What the proxies have agreed on.
    others: Mutex<Agreed>,
    /// Which server it should be, by its id and address, if they have to choose another.
    pub wish: watch::Sender<Option<(String, String)>>,
}

/// A connection of the monitoring user.
enum Look {
    Mysql(BackConn),
    Postgresql(auth::Own),
    /// And what to send to wait for news.
    Mongodb(Box<mongo::auth::Own>, Option<Vec<u8>>),
}

/// MySQL and MariaDB measure the lag in whole seconds.
const ROUNDING_MS: u64 = 1_000;
const MAX_SERVERS: usize = 64;
const FORGET_MS: u64 = 600_000;
/// So long we remember a primary that is gone, also from the names. Until then a writable replica is no replacement.
const FORGET_PRIMARY_MS: u64 = 60_000;

/// For a Unix socket there is no name, and no TLS.
pub fn name_of(address: &str) -> Option<ServerName<'static>> {
    let host = address.rsplit_once(':').map_or(address, |x| x.0).trim_matches(['[', ']']).to_string();
    ServerName::try_from(host).ok()
}
fn server(address: &str, configured: bool, origin: Option<&str>) -> Arc<Server> {
    Arc::new(Server {
        address: address.into(),
        origin: origin.map(String::from),
        configured: AtomicBool::new(configured),
        name: name_of(origin.unwrap_or(address)),
        info: Default::default(),
        seen: Default::default(),
        sessions: AtomicU64::new(0),
        connects: AtomicU64::new(0),
        away: Default::default(),
        open: AtomicU64::new(0),
        active: AtomicU64::new(0),
        stray: AtomicBool::new(false),
    })
}

/// Counts a connection to a server while it is open.
pub struct Opened(Arc<Server>);
impl Opened {
    pub fn new(s: &Arc<Server>) -> Self {
        s.open.fetch_add(1, Relaxed);
        Opened(s.clone())
    }
}
impl Drop for Opened {
    fn drop(&mut self) {
        self.0.open.fetch_sub(1, Relaxed);
    }
}
/// Counts it while it runs a command.
pub struct Busy(Arc<Server>);
impl Busy {
    pub fn new(s: Arc<Server>) -> Self {
        s.active.fetch_add(1, Relaxed);
        Busy(s)
    }
    /// How many queries run on the server now, this one included.
    pub fn all(&self) -> f32 {
        self.0.active.load(Relaxed) as f32
    }
}
impl Drop for Busy {
    fn drop(&mut self) {
        self.0.active.fetch_sub(1, Relaxed);
    }
}

impl Server {
    /// Somebody has tried to connect.
    pub fn tried<T>(&self, r: Result<T>) -> Result<T> {
        let mut away = self.away.lock();
        if r.is_err() || away.is_some() {
            *away = r.as_ref().err().map(|e| format!("{e:#}"));
        }
        drop(away);
        r
    }
    pub fn configured(&self) -> bool {
        self.configured.load(Relaxed)
    }
    /// As it is called in the configuration, for example where it has an account of its own.
    pub fn named(&self) -> &str {
        self.origin.as_deref().unwrap_or(&self.address)
    }
    /// How old the data here can be, at most. None = unknown.
    pub fn behind_ms(&self) -> Option<u64> {
        let s = self.seen.load();
        let f = s.facts.as_ref()?;
        let rounding = if f.wal.is_some() { 0 } else { ROUNDING_MS };
        Some(f.lag_ms? + rounding + now_ms().saturating_sub(s.at))
    }
}

impl Topology {
    pub fn new(cfg: &Config) -> Self {
        let servers: Vec<_> = cfg.backend.address.0.iter().map(|a| server(a, true, None)).collect();
        let first = servers[0].clone();
        let fixed = !cfg.monitor.on() && cfg.protocol != Protocol::Mongodb;
        let view = View { kind: "single", primary: fixed.then(|| first.clone()), ..Default::default() };
        Topology {
            cfg: Live::new(Settings::of(cfg)),
            watchers: Default::default(),
            finder: Default::default(),
            behind: Default::default(),
            servers: ArcSwap::from_pointee(servers),
            view: watch::Sender::new(Arc::new(view)),
            last: Mutex::new(fixed.then_some(first)),
            twins: Default::default(),
            protocol: cfg.protocol,
            top: Default::default(),
            past: Default::default(),
            others: Default::default(),
            wish: watch::Sender::new(None),
        }
    }

    /// Other proxies may have a choice, which comes from `writer::agree`.
    pub fn with_others(&self) {
        self.others.lock().on = self.protocol != Protocol::Mongodb;
    }
    pub fn choice(&self) -> Option<Choice> {
        self.others.lock().choice.clone()
    }
    /// What the others have chosen, if anything. None: nobody knows at the moment.
    pub fn agreed(&self, c: Option<Option<Choice>>) {
        let mut last = self.last.lock();
        let mut o = self.others.lock();
        let was = (o.known, o.away, o.choice.clone());
        o.away = c.is_none();
        if let Some(c) = c {
            (o.known, o.choice) = (true, c);
        }
        let same = was == (o.known, o.away, o.choice.clone());
        drop(o);
        if !same && self.monitored() {
            let servers = self.servers.load_full();
            self.decide(&mut last, &servers);
        }
    }

    /// Several servers could be the primary: not only our own history decides. `again`: decide with this one as the last.
    fn settle(
        &self,
        d: Decision,
        look: &[Option<Facts>],
        servers: &[Arc<Server>],
        start: bool,
        again: impl Fn(usize) -> Decision,
    ) -> (Decision, &'static str) {
        let id = |i: usize| look[i].as_ref().map(|f| f.id.as_str()).filter(|i| !i.is_empty());
        let several = !d.candidates.is_empty();
        // At the start, one that comes earlier in the configuration may only be slower to answer.
        let unseen = |i: &usize| start && servers[*i].seen.load().at == 0;
        const WAIT: Option<(&str, Vec<usize>)> = Some(("asking the servers for the first time", vec![]));
        if d.any && self.cfg.writer == Writer::First {
            let all = (0..servers.len()).filter(|i| d.candidates.contains(i) || unseen(i));
            let all = all.map(|i| (i, servers[i].named(), &*servers[i].address));
            let first = writer::first(&self.cfg.addresses.0, all);
            return match first {
                Some(i) if unseen(&i) => (Decision { primary: None, problem: WAIT, ..d }, writer::SETTING),
                first => (first.map_or(d, again), writer::SETTING),
            };
        }
        let o = self.others.lock();
        let alone = if several { writer::ALONE } else { writer::SERVERS };
        let chosen = o.choice.as_ref().map(|c| c.id.as_str());
        let wish = |p: Option<usize>| {
            let Some((i, id)) = p.and_then(|i| Some((i, id(i)?))) else { return };
            if chosen != Some(id) {
                self.wish.send_replace(Some((id.into(), servers[i].address.clone())));
            }
        };
        if !several {
            // The next time that there are several, this is the last one.
            if chosen.is_some() && look.iter().any(|f| f.is_some()) {
                wish(d.primary);
            }
            return (d, alone);
        }
        if let Some(i) = d.candidates.iter().copied().find(|i| chosen.is_some() && id(*i) == chosen) {
            self.wish.send_replace(None);
            return (again(i), if o.away { writer::ALONE } else { writer::PROXIES });
        }
        // Also the one that the others have chosen.
        let before = if chosen.is_some() { servers.len() } else { d.primary.unwrap_or(0) };
        if d.any && (0..before).any(|i| unseen(&i)) {
            return (Decision { primary: None, problem: WAIT, ..d }, alone);
        }
        if o.away || !o.on {
            return (d, alone);
        }
        let problem = match (o.known, d.primary) {
            (false, _) => "asking FoundationDB which server the other proxies write to",
            (true, None) => return (d, alone),
            (true, p) => {
                wish(p);
                "several servers could take writes, and the proxies are choosing one"
            }
        };
        (Decision { primary: None, problem: Some((problem, vec![])), ..d }, alone)
    }

    pub fn monitored(&self) -> bool {
        // MongoDB tells everybody.
        self.cfg.monitor.on() || self.protocol == Protocol::Mongodb
    }
    pub fn now(&self) -> Arc<View> {
        self.view.borrow().clone()
    }

    /// The primary, waiting for one if necessary, for example during a failover.
    pub async fn primary(&self, wait: Duration) -> Result<Arc<Server>> {
        if let Some(p) = &self.view.borrow().primary {
            return Ok(p.clone());
        }
        let mut rx = self.view.subscribe();
        let r = tokio::time::timeout(wait, rx.wait_for(|v| v.primary.is_some())).await;
        if let Ok(Ok(v)) = r {
            return Ok(v.primary.clone().unwrap());
        }
        let v = self.now();
        anyhow::bail!("no primary: {}", v.problem.as_deref().unwrap_or("unknown reason"))
    }

    /// Until another server than this one is the primary.
    pub async fn moved(&self, from: &Arc<Server>) {
        let other = |v: &Arc<View>| v.primary.as_ref().is_some_and(|p| !Arc::ptr_eq(p, from));
        if self.view.subscribe().wait_for(other).await.is_err() {
            std::future::pending::<()>().await;
        }
    }

    /// The usable replica with the fewest sessions. If there are several, any of them: with many proxies that have few
    /// sessions each, all would use the same one otherwise.
    pub fn replica(&self, except: &[Arc<Server>]) -> Option<Arc<Server>> {
        let v = self.view.borrow();
        let ok = v.reads.iter().filter(|s| !except.iter().any(|x| Arc::ptr_eq(x, s)));
        let all: Vec<_> = ok.map(|s| (s.sessions.load(Relaxed), s)).collect();
        let fewest = all.iter().map(|x| x.0).min()?;
        let all: Vec<_> = all.iter().filter(|x| x.0 == fewest).collect();
        let mut b = [0; 2];
        if all.len() > 1 {
            let _ = aws_lc_rs::rand::fill(&mut b);
        }
        Some(all[u16::from_ne_bytes(b) as usize % all.len()].1.clone())
    }

    /// Watch the servers for as long as the process runs.
    pub fn start(self: &Arc<Self>, b: &Arc<Backend>) {
        if self.monitored() {
            self.watch_all(b);
            self.find(b);
        }
    }

    /// Except for those of which we do not know yet whether the name means several servers.
    fn watch_all(self: &Arc<Self>, b: &Arc<Backend>) {
        for s in self.servers.load().iter().filter(|s| s.origin.is_some() || !names::is_name(&s.address)) {
            self.watch(b, s.clone());
        }
    }

    /// Look up the names in the configuration now, and then again and again.
    fn find(self: &Arc<Self>, b: &Arc<Backend>) {
        let (me, b) = (self.clone(), b.clone());
        let task = names::any(&self.cfg.addresses).then(|| {
            crate::log::spawn(async move {
                loop {
                    let all: Vec<_> = me.cfg.addresses.0.iter().filter(|a| names::is_name(a)).cloned().collect();
                    for name in all {
                        let found = names::look_up(&name).await;
                        me.found(&b, &name, found.unwrap_or_default());
                    }
                    tokio::time::sleep(names::AGAIN).await;
                }
            })
            .abort_handle()
        });
        if let Some(old) = std::mem::replace(&mut *self.finder.lock(), task) {
            old.abort();
        }
    }

    /// The servers behind a name. Empty = unknown.
    fn found(self: &Arc<Self>, b: &Arc<Backend>, name: &str, all: Vec<String>) {
        let mut last = self.last.lock();
        let old = self.servers.load_full();
        let mut servers = Vec::clone(&old);
        let mine = |s: &Arc<Server>| s.origin.as_deref() == Some(name);
        let several = all.len() > 1 || !all.is_empty() && old.iter().any(mine);
        if several && self.cfg.addresses.0.iter().any(|a| a == name) {
            let mut twins = self.twins.lock();
            let before = self.behind.lock().insert(name.into(), all.clone()).unwrap_or_default();
            // Another server can get an address that became free. And with no server left, a second way to one is welcome.
            let none = !old.iter().any(|s| s.seen.load().facts.is_some());
            for a in before.iter().filter(|a| none || !all.contains(a)) {
                twins.remove(a);
            }
            servers.retain(|s| {
                let seen = s.seen.load();
                let recent = || seen.down_since + FORGET_PRIMARY_MS > now_ms();
                let remembered = last.as_ref().is_some_and(|l| Arc::ptr_eq(l, s)) && recent();
                match () {
                    _ if mine(s) => all.contains(&s.address) || seen.facts.is_some() || remembered,
                    // Found by other means before.
                    _ if all.contains(&s.address) => s.configured(),
                    _ => s.address != name,
                }
            });
            for a in all.iter().filter(|a| !twins.contains(*a)) {
                if servers.len() < MAX_SERVERS && !servers.iter().any(|s| s.address == *a) {
                    servers.push(server(a, false, Some(name)));
                }
            }
        }
        let here = |s: &Arc<Server>, all: &[Arc<Server>]| all.iter().any(|x| Arc::ptr_eq(x, s));
        let new: Vec<_> = servers.iter().filter(|s| !here(s, &old)).collect();
        let gone: Vec<_> = old.iter().filter(|s| !here(s, &servers)).collect();
        if !new.is_empty() || !gone.is_empty() {
            let list = |v: &[&Arc<Server>]| v.iter().map(|s| s.address.as_str()).collect::<Vec<_>>().join(", ");
            let gone: Vec<_> = gone.into_iter().filter(|s| s.address != name).collect();
            if !new.is_empty() {
                tracing::info!("{name} leads to {}", list(&new));
            }
            if !gone.is_empty() {
                tracing::info!("{name} does not lead to {} any more", list(&gone));
            }
            self.watchers.lock().retain(|(s, w)| {
                let stays = here(s, &servers);
                if !stays {
                    w.abort();
                }
                stays
            });
            if last.as_ref().is_some_and(|l| !here(l, &servers)) {
                *last = None;
            }
            self.servers.store(Arc::new(servers.clone()));
            self.decide(&mut last, &servers);
        }
        for s in servers.iter().filter(|s| s.named() == name) {
            self.watch(b, s.clone());
        }
    }

    /// Nobody asks the servers any more.
    pub fn stop(&self) {
        self.watchers.lock().drain(..).for_each(|w| w.1.abort());
        if let Some(f) = self.finder.lock().take() {
            f.abort();
        }
    }

    /// Other servers, or another way to look at them. Sessions on servers that remain are not touched.
    pub fn apply(self: &Arc<Self>, b: &Arc<Backend>, all: &Config) {
        // Keeps those who watch the servers from changing the list meanwhile.
        let mut last = self.last.lock();
        let new = Settings::of(all);
        let same = format!("{:?}", new.monitor) == format!("{:?}", self.cfg.monitor) && new.reader == self.cfg.reader;
        self.cfg.set(new);
        let old = self.servers.load_full();
        let named = |s: &Arc<Server>| all.backend.address.0.iter().any(|a| a == s.named());
        let peers: HashSet<String> = (old.iter().filter(|s| named(s)))
            .filter_map(|s| s.seen.load().facts.clone())
            .flat_map(|f| f.peers.into_iter().map(|p| p.0.to_lowercase()))
            .collect();
        let found = self.monitored() && self.cfg.monitor.discover;
        let stays = |s: &&Arc<Server>| {
            named(s) || found && (!s.configured() || peers.contains(&s.address.to_lowercase())) && old.iter().any(named)
        };
        let monitored = self.monitored();
        let of = |a: &String| {
            // Without somebody who asks the servers, a name is one server, whatever it leads to.
            let known = |s: &&Arc<Server>| s.named() == a && (monitored || s.origin.is_none());
            let known: Vec<_> = old.iter().filter(known).cloned().collect();
            if known.is_empty() { vec![server(a, true, None)] } else { known }
        };
        let mut servers: Vec<_> = all.backend.address.0.iter().flat_map(of).collect();
        servers.iter().for_each(|s| s.configured.store(s.origin.is_none(), Relaxed));
        for s in old.iter().filter(stays).filter(|s| !named(s)) {
            s.configured.store(false, Relaxed);
            servers.push(s.clone());
        }
        let here = |s: &Arc<Server>| servers.iter().any(|x| Arc::ptr_eq(x, s));
        if last.as_ref().is_some_and(|l| !here(l)) {
            *last = None;
        }
        if !old.iter().any(here) {
            // Another cluster, perhaps.
            *self.top.lock() = None;
            *self.past.lock() = Default::default();
            self.twins.lock().clear();
        }
        self.watchers.lock().retain(|(s, w)| {
            let stays = same && here(s);
            if !stays {
                w.abort();
            }
            stays
        });
        self.servers.store(Arc::new(servers.clone()));
        if !self.monitored() {
            servers.iter().for_each(|s| s.seen.store(Default::default()));
            self.finder.lock().take().iter().for_each(|f| f.abort());
            *last = Some(servers[0].clone());
            self.view.send_replace(Arc::new(View { kind: "single", primary: last.clone(), ..Default::default() }));
            return;
        }
        self.watch_all(b);
        self.find(b);
        self.decide(&mut last, &servers);
    }

    /// Unless somebody does already.
    fn watch(self: &Arc<Self>, b: &Arc<Backend>, s: Arc<Server>) {
        if self.watchers.lock().iter().any(|w| Arc::ptr_eq(&w.0, &s) && !w.1.is_finished()) {
            return;
        }
        let (me, b) = (self.clone(), b.clone());
        let server = s.clone();
        let task = crate::log::spawn(async move {
            let account = me.cfg.monitor.login(s.named());
            let mut conn: Option<Look> = None;
            let mut failed = 0;
            loop {
                let at = now_ms();
                let (new, before) = (conn.is_none(), s.connects.load(Relaxed));
                let look = async {
                    if conn.is_none() {
                        conn = Some(match me.protocol {
                            Protocol::Postgresql => {
                                Look::Postgresql(log_in!(account, |u, p| auth::login_any(&b, &s, u, p, &[]).await)?)
                            }
                            Protocol::Mysql => Look::Mysql(log_in!(account, |u, p| b.login(&s, u, p, 0).await)?),
                            Protocol::Mongodb => {
                                Look::Mongodb(Box::new(mongo::auth::login(&b, &s, "", "").await?), None)
                            }
                        });
                    }
                    let reader = me.cfg.reader.as_ref().map(|r| r.name()).unwrap_or_default();
                    match conn.as_mut().unwrap() {
                        Look::Mysql(c) => facts(c, &reader).await,
                        Look::Postgresql(c) => {
                            let mut f = pg::facts(&mut c.c, &reader).await?;
                            me.lag(&s, &mut f, at);
                            Ok(f)
                        }
                        Look::Mongodb(c, version) => {
                            let (mut f, v) = mongo::topology::facts(c).await?;
                            *version = v;
                            me.lag(&s, &mut f, at);
                            Ok(f)
                        }
                    }
                };
                let limit = Duration::from_millis(me.cfg.monitor.interval.0.max(2_000));
                let r = tokio::time::timeout(limit, look).await.unwrap_or_else(|_| Err(anyhow::anyhow!("no answer")));
                match r {
                    Ok(f) => {
                        failed = 0;
                        s.seen.store(Arc::new(Seen {
                            at,
                            facts: Some(f),
                            error: None,
                            down_since: 0,
                            no_login: false,
                        }));
                    }
                    Err(e) => {
                        conn = None;
                        failed += 1;
                        if failed == 1 && s.seen.load().facts.is_some() {
                            continue; // the connection may simply have timed out
                        }
                        let old = s.seen.load();
                        if old.error.is_none() {
                            tracing::warn!(server = s.address, "{}: {e:#}", s.address);
                        }
                        let no_login = new && s.connects.load(Relaxed) > before;
                        let down_since = if old.down_since > 0 { old.down_since } else { at };
                        s.seen.store(Arc::new(Seen {
                            at,
                            facts: None,
                            error: Some(format!("{e:#}")),
                            down_since,
                            no_login,
                        }));
                    }
                }
                if !me.update(&b, &s) {
                    return;
                }
                let time = me.cfg.monitor.interval.get();
                match &mut conn {
                    // Told at once when something changes.
                    Some(Look::Mongodb(c, Some(v))) => {
                        let news = tokio::time::timeout(time + limit, mongo::topology::wait(c, v, time)).await;
                        // The answer may still come, when nobody expects it.
                        if !matches!(news, Ok(Ok(_))) {
                            conn = None;
                        }
                    }
                    _ => tokio::time::sleep(time).await,
                }
            }
        });
        let mut all = self.watchers.lock();
        all.retain(|w| !w.1.is_finished());
        all.push((server, task.abort_handle()));
    }

    /// PostgreSQL: a replica has everything that the primary had written when it was at the same position. The time of the
    /// last transaction, which PostgreSQL offers, says nothing while there are none.
    fn lag(&self, s: &Arc<Server>, f: &mut Facts, at: u64) {
        let Some(w) = &f.wal else { return };
        let mut past = self.past.lock();
        let who = format!("{} {} {}", s.address, w.system, w.timeline);
        if !f.read_only {
            if self.now().primary.as_ref().is_some_and(|p| Arc::ptr_eq(p, s)) {
                if past.0 != who {
                    *past = (who, Default::default());
                }
                past.1.push_back((at, w.lsn));
                let keep = (2 * self.cfg.max_lag).max(60_000);
                while past.1.front().is_some_and(|p| p.0 + keep < at) {
                    past.1.pop_front();
                }
            }
            f.lag_ms = Some(0);
        } else if past.0.ends_with(&format!(" {} {}", w.system, w.timeline)) {
            f.lag_ms = past.1.iter().rev().find(|p| p.1 <= w.lsn).map(|p| at.saturating_sub(p.0));
        }
    }

    /// Something was learned about a server. False if it need not be watched any more.
    fn update(self: &Arc<Self>, b: &Arc<Backend>, s: &Arc<Server>) -> bool {
        // Also keeps updates of several servers in order.
        let mut last = self.last.lock();
        let mut servers = Vec::clone(&self.servers.load());
        let seen: Vec<Arc<Seen>> = servers.iter().map(|s| s.seen.load_full()).collect();
        let id = |i: usize| seen[i].facts.as_ref().map(|f| f.id.as_str());
        if !servers.iter().any(|x| Arc::ptr_eq(x, s)) {
            return false; // other settings came meanwhile
        }
        // The same server under another address, or found once and gone for long.
        if let Some(me) = servers.iter().position(|x| Arc::ptr_eq(x, s)).filter(|_| !s.configured()) {
            // An address behind a name of the configuration is better than one that we have found.
            let better = |i: usize| s.origin.is_none() || servers[i].configured() || servers[i].origin.is_some();
            let twin = id(me).is_some() && (0..servers.len()).any(|i| i != me && id(i) == id(me) && better(i));
            let gone = s.origin.is_none() && seen[me].down_since > 0 && seen[me].down_since + FORGET_MS < now_ms();
            if twin {
                self.twins.lock().insert(s.address.to_lowercase());
            }
            if twin || gone {
                servers.remove(me);
                self.servers.store(Arc::new(servers));
                return false;
            }
        }
        if self.cfg.monitor.discover {
            let known: HashSet<String> = servers.iter().map(|s| s.address.to_lowercase()).collect();
            let ids: HashSet<String> = seen.iter().filter_map(|s| Some(s.facts.as_ref()?.id.clone())).collect();
            for (a, id) in s.seen.load().facts.iter().flat_map(|f| f.peers.clone()) {
                let twin = self.twins.lock().contains(&a.to_lowercase());
                let new = !twin && !known.contains(&a.to_lowercase()) && id.is_none_or(|i| !ids.contains(&i));
                if new && servers.len() < MAX_SERVERS && !servers.iter().any(|x| x.address == a) {
                    tracing::info!(server = a, "found server {a} through {}", s.address);
                    let n = server(&a, false, None);
                    servers.push(n.clone());
                    self.watch(b, n);
                }
            }
            if servers.len() != self.servers.load().len() {
                self.servers.store(Arc::new(servers.clone()));
            }
        }
        self.decide(&mut last, &servers);
        true
    }

    /// Who is what, from what is known of the servers.
    fn decide(&self, last: &mut Option<Arc<Server>>, servers: &[Arc<Server>]) {
        let seen: Vec<Arc<Seen>> = servers.iter().map(|s| s.seen.load_full()).collect();
        let old = self.now();
        let at = |s: &Arc<Server>| servers.iter().position(|x| Arc::ptr_eq(x, s));
        let look: Vec<Option<Facts>> = servers.iter().map(|s| s.seen.load().facts.clone()).collect();
        let was: Vec<usize> = old.reads.iter().filter_map(at).collect();
        let stray: Vec<bool> = servers.iter().map(|s| s.stray.load(Relaxed)).collect();
        let before = last.as_ref().and_then(at);
        let (d, by) = if self.protocol != Protocol::Mysql {
            let mut top = self.top.lock();
            let of = if self.protocol == Protocol::Mongodb { mongo::topology::decide } else { pg::decide };
            let of = |last| of(&look, last, &was, &top, self.cfg.max_lag);
            let (d, by) = self.settle(of(before), &look, servers, before.is_none(), |i| of(Some(i)));
            let of = d.primary.and_then(|i| look[i].as_ref()?.wal.clone());
            // Also a replica can be the first to tell of a promotion.
            let system = of.as_ref().or(top.as_ref()).map(|w| w.system.clone());
            let all = look.iter().flatten().filter_map(|f| f.wal.as_ref()).chain(top.as_ref());
            let new = all.filter(|w| Some(&w.system) == system.as_ref()).max_by_key(|w| w.timeline).cloned();
            *top = new;
            (d, by)
        } else {
            let of = |last| decide(&look, last, &was, &stray, self.cfg.max_lag);
            self.settle(of(before), &look, servers, before.is_none(), |i| of(Some(i)))
        };
        for (i, f) in look.iter().enumerate() {
            let Some(f) = f else { continue };
            let alone = !f.read_only && f.source.is_none();
            if !alone || d.primary == Some(i) {
                servers[i].stray.store(false, Relaxed);
            } else if d.primary.is_some_and(|p| look[p].is_some() && seen[p].at > seen[i].at) {
                // The primary was there after this one had become writable. Otherwise, it may just have been promoted
                // because the primary has crashed, and we only did not know yet.
                servers[i].stray.store(true, Relaxed);
            }
        }
        let names = |v: &[usize]| v.iter().map(|i| servers[*i].address.clone()).collect::<Vec<_>>().join(", ");
        let problem =
            d.problem.map(|(text, v)| if v.is_empty() { text.into() } else { format!("{text}: {}", names(&v)) });
        let new = View {
            kind: d.kind,
            primary: d.primary.map(|i| servers[i].clone()),
            reads: d.reads.iter().map(|i| servers[*i].clone()).collect(),
            problem,
            by,
        };
        let a = |s: &Option<Arc<Server>>| s.as_ref().map(|s| s.address.clone());
        let list = |v: &View| v.reads.iter().map(|s| s.address.clone()).collect::<Vec<_>>();
        if a(&old.primary) == a(&new.primary)
            && list(&old) == list(&new)
            && old.problem == new.problem
            && old.kind == new.kind
            && old.by == new.by
        {
            return;
        }
        // While servers are still being asked for the first time, there is nothing to complain about.
        let starting = seen.iter().any(|s| s.at == 0);
        match (&new.primary, &new.problem) {
            (Some(p), _) if a(&old.primary) != a(&new.primary) => {
                let by = if by == writer::SERVERS { String::new() } else { format!(", chosen by {by}") };
                tracing::info!(server = p.address, "primary is {} ({}{by})", p.address, new.kind)
            }
            (_, Some(e)) if !starting && old.problem != new.problem => tracing::warn!("{e}"),
            _ => {}
        }
        if list(&old) != list(&new) {
            tracing::info!(
                "replicas for reading: {}",
                if new.reads.is_empty() { "none".into() } else { names(&d.reads) }
            );
        }
        if new.primary.is_some() {
            *last = new.primary.clone();
        }
        self.view.send_replace(Arc::new(new));
    }
}

#[derive(Debug, Default, PartialEq)]
pub struct Decision {
    pub kind: &'static str,
    pub primary: Option<usize>,
    pub reads: Vec<usize>,
    pub problem: Option<(&'static str, Vec<usize>)>,
    /// If several could be the primary, and only `last` decides.
    pub candidates: Vec<usize>,
    /// Any of them may take writes.
    pub any: bool,
}

/// Roles from what the servers say. `last` = the primary so far, `was` = replicas in use so far.
fn decide(s: &[Option<Facts>], last: Option<usize>, was: &[usize], stray: &[bool], max_lag: u64) -> Decision {
    let up: Vec<(usize, &Facts)> = s.iter().enumerate().filter_map(|(i, f)| Some((i, f.as_ref()?))).collect();
    let mut d = Decision { kind: "single", ..Default::default() };
    // Comes back into use only when it has clearly caught up, so that it does not change all the time.
    let in_time =
        |i: usize, lag: Option<u64>| lag.is_some_and(|l| l <= if was.contains(&i) { max_lag } else { max_lag / 2 });
    let keep_or_first = |v: &[usize]| last.filter(|l| v.contains(l)).or(v.first().copied());

    if up.iter().any(|(_, f)| f.galera.is_some()) {
        d.kind = "galera";
        let ready: Vec<usize> = up.iter().filter(|(_, f)| f.galera == Some(true)).map(|x| x.0).collect();
        // Any node takes writes. Using one avoids conflicts between nodes.
        let writable: Vec<usize> = ready.iter().copied().filter(|i| !s[*i].as_ref().unwrap().read_only).collect();
        d.primary = keep_or_first(&writable);
        (d.candidates, d.any) = (writable, true);
        d.reads = ready
            .into_iter()
            .filter(|i| Some(*i) != d.primary && in_time(*i, s[*i].as_ref().unwrap().lag_ms))
            .collect();
        if d.primary.is_none() {
            d.problem = Some(("no Galera node is synced and writable", vec![]));
        }
        return d;
    }
    if up.iter().any(|(_, f)| f.member.is_some()) {
        d.kind = "group replication";
        let is = |f: &Facts, role: &str| {
            f.member.as_ref().is_some_and(|m| m.0 == "ONLINE" && (role.is_empty() || m.1 == role))
        };
        let primaries: Vec<usize> = up.iter().filter(|(_, f)| is(f, "PRIMARY") && !f.read_only).map(|x| x.0).collect();
        d.primary = keep_or_first(&primaries);
        if primaries.len() > 1 {
            (d.candidates, d.any) = (primaries, true);
        }
        d.reads = up
            .iter()
            .filter(|(i, f)| is(f, "") && Some(*i) != d.primary && in_time(*i, f.lag_ms))
            .map(|x| x.0)
            .collect();
        if d.primary.is_none() {
            d.problem = Some(("no member is online as a writable primary", vec![]));
        }
        return d;
    }

    // Classic replication.
    let source = |f: &Facts| -> Option<usize> {
        let r = f.source.as_ref()?;
        let same = |x: &Facts| if r.id.is_empty() { x.server_id == r.server_id } else { x.id == r.id };
        up.iter().find(|(_, x)| same(x)).map(|x| x.0)
    };
    if up.len() > 1 || up.iter().any(|(_, f)| f.source.is_some()) {
        d.kind = "replication";
    }
    let writable: Vec<usize> = up.iter().filter(|(_, f)| !f.read_only).map(|x| x.0).collect();
    let roots: Vec<usize> = up.iter().filter(|(_, f)| f.source.is_none()).map(|x| x.0).collect();
    let both: Vec<usize> = writable.iter().copied().filter(|i| roots.contains(i)).collect();
    let followers = |i: usize| up.iter().filter(|(_, f)| source(f) == Some(i)).count();
    d.primary = match (&writable[..], &both[..]) {
        ([], _) => match &roots[..] {
            // A primary that was made read-only: reading works, and writing gives the error it should.
            [one] if last.is_none() || last == Some(*one) => Some(*one),
            _ => None,
        },
        ([one], _) => {
            // The only writable server we can see may be a replica somebody forgot to protect.
            let orphan =
                s[*one].as_ref().unwrap().source.is_some() && last.is_some_and(|l| l != *one && s[l].is_none());
            (!orphan).then_some(*one)
        }
        (_, [one]) => Some(*one),
        // Servers that replicate from each other: any will do, but always the same.
        (w, []) => {
            (d.candidates, d.any) = (w.to_vec(), true);
            let gone = last.is_some_and(|l| s[l].is_none());
            keep_or_first(w).filter(|p| !gone || followers(*p) > 0)
        }
        // Several servers that could be the primary. The one others follow is.
        (_, many) => {
            let most = many.iter().map(|i| followers(*i)).max().unwrap_or(0);
            let v: Vec<usize> = many.iter().copied().filter(|i| followers(*i) == most).collect();
            if v.len() > 1 {
                d.candidates = v.clone();
                d.problem = Some(("several writable servers that do not replicate from each other", v.clone()));
            }
            match &v[..] {
                [one] => Some(*one),
                _ => last.filter(|l| v.contains(l)),
            }
        }
    };
    if let Some(p) = d.primary.filter(|p| stray.get(*p) == Some(&true) && followers(*p) == 0) {
        // The primary may be on the way to another server, or only be out of sight. Do not go to old data.
        let reading = |l: &usize| roots.contains(l);
        d.primary = last.filter(reading);
        if d.primary.is_none() {
            d.problem =
                Some(("the primary is missing; not used because it was writable before without being it", vec![p]));
        }
    }
    if up.is_empty() {
        // Perhaps only the monitoring fails. If the primary is really gone, connecting to it fails too.
        d.primary = last;
    }
    if (d.primary.is_none() || up.is_empty()) && d.problem.is_none() {
        d.problem = Some(match &writable[..] {
            _ if up.is_empty() => ("no server answers the monitoring user", vec![]),
            [] => ("no server is writable", vec![]),
            w => ("the primary does not answer and none has taken over; these are writable replicas", w.to_vec()),
        });
    }
    // Usable are those that get everything from the primary, directly or through others.
    for (i, f) in &up {
        let (mut lag, mut at, mut f) = (Some(0), *i, *f);
        for _ in 0..s.len() {
            if Some(at) == d.primary {
                break;
            }
            let ok = f.source.as_ref().is_some_and(|r| r.running);
            lag = lag.filter(|_| ok).and_then(|l: u64| Some(l + f.lag_ms?));
            let Some(up) = source(f) else {
                lag = None;
                break;
            };
            at = up;
            f = s[up].as_ref().unwrap();
        }
        if d.primary.is_some() && Some(*i) != d.primary && Some(at) == d.primary && in_time(*i, lag) {
            d.reads.push(*i);
        }
    }
    d
}

/// Ask a server about its role. `reader`: the account with which proxies read the binary log.
async fn facts(c: &mut BackConn, reader: &str) -> Result<Facts> {
    let get = |r: &Row, names: &[&str]| -> String {
        names.iter().find_map(|n| r.get(*n)).cloned().flatten().unwrap_or_default()
    };
    let base = rows(
        c,
        "select @@version as version, @@read_only as ro, @@server_id as sid, @@hostname as host, @@port as port",
    )
    .await?;
    let base = base.first().context("empty answer")?;
    let maria = get(base, &["version"]).contains("MariaDB");
    let mut f = Facts {
        read_only: !matches!(get(base, &["ro"]).as_str(), "0" | "OFF"),
        server_id: get(base, &["sid"]),
        ..Default::default()
    };
    f.id = format!("{}:{}:{}", get(base, &["host"]), get(base, &["port"]), f.server_id);
    if !maria {
        let more = rows(c, "select @@server_uuid as id, @@global.super_read_only as ro").await?;
        if let Some(r) = more.first() {
            f.id = get(r, &["id"]);
            f.read_only |= get(r, &["ro"]) == "1";
        }
    }
    let port = get(base, &["port"]);

    // Galera
    let status = rows(c, "show global status where variable_name in ('wsrep_local_state', 'wsrep_cluster_status', 'wsrep_ready', 'wsrep_connected', 'wsrep_incoming_addresses')").await?;
    let wsrep: HashMap<String, String> =
        status.iter().map(|r| (get(r, &["variable_name"]).to_lowercase(), get(r, &["value"]))).collect();
    if wsrep.get("wsrep_connected").is_some_and(|v| v == "ON") {
        let is = |k: &str, v: &str| wsrep.get(k).is_some_and(|x| x.eq_ignore_ascii_case(v));
        // 4 = synced
        f.galera =
            Some(is("wsrep_local_state", "4") && is("wsrep_cluster_status", "Primary") && is("wsrep_ready", "ON"));
        f.lag_ms = Some(0);
        let list = wsrep.get("wsrep_incoming_addresses").cloned().unwrap_or_default();
        f.peers = list
            .split(',')
            .map(str::trim)
            .filter(|a| a.contains(':') && !a.ends_with(":0"))
            .map(|a| (a.into(), None))
            .collect();
        return Ok(f);
    }

    // Group Replication
    if !maria {
        let q = "select member_id as id, member_host as host, member_port as port, member_state as state, member_role as role from performance_schema.replication_group_members";
        let m = rows(c, q).await.unwrap_or_default();
        if let Some(me) = m.iter().find(|r| get(r, &["id"]) == f.id && !get(r, &["state"]).is_empty()) {
            let online = m.iter().filter(|r| get(r, &["state"]) == "ONLINE").count();
            let state = get(me, &["state"]);
            // Without a majority nothing can be written, and what is read may be old.
            let state = if state == "ONLINE" && online * 2 <= m.len() { "NO MAJORITY".into() } else { state };
            if state != "OFFLINE" {
                f.member = Some((state, get(me, &["role"])));
                f.peers = m
                    .iter()
                    .map(|r| (format!("{}:{}", get(r, &["host"]), get(r, &["port"])), Some(get(r, &["id"]))))
                    .collect();
                // Seconds since the last applied transaction was committed at its origin, if there are more to apply.
                let q = "select if(s.count_transactions_remote_in_applier_queue = 0, 0, greatest(0, timestampdiff(second, \
                         (select max(last_applied_transaction_original_commit_timestamp) from \
                         performance_schema.replication_applier_status_by_worker where channel_name = 'group_replication_applier'), \
                         now(6)))) as lag_s from performance_schema.replication_group_member_stats s where s.member_id = @@server_uuid";
                let l = rows(c, q).await?;
                f.lag_ms = l.first().and_then(|r| get(r, &["lag_s"]).parse::<u64>().ok()).map(|s| s * 1000);
                return Ok(f);
            }
        }
    }

    // Classic replication: what this server follows ...
    let mut st = rows(c, if maria { "show all slaves status" } else { "show replica status" }).await;
    if st.is_err() && !maria {
        st = rows(c, "show slave status").await;
    }
    let st = st.context("the monitoring user needs the privilege REPLICATION CLIENT")?;
    if !st.is_empty() {
        let mut lag = Some(0);
        let mut src = Source { running: true, ..Default::default() };
        // With several channels, the slowest counts.
        for r in &st {
            let on = |a: &str, b: &str| get(r, &[a, b]) == "Yes";
            src.running &=
                on("replica_io_running", "slave_io_running") && on("replica_sql_running", "slave_sql_running");
            let l = get(r, &["seconds_behind_source", "seconds_behind_master"]).parse::<u64>().ok();
            lag = lag.zip(l).map(|(a, b): (u64, u64)| a.max(b * 1000));
            src.address =
                format!("{}:{}", get(r, &["source_host", "master_host"]), get(r, &["source_port", "master_port"]));
            src.id = get(r, &["source_uuid", "master_uuid"]);
            src.server_id = get(r, &["source_server_id", "master_server_id"]);
        }
        f.lag_ms = lag.filter(|_| src.running);
        f.peers.push((src.address.clone(), Some(src.id.clone()).filter(|i| !i.is_empty())));
        f.source = Some(src);
    } else {
        f.lag_ms = Some(0);
    }
    // ... and who follows it. Needs more privileges, so it may be refused.
    let r = rows(c, if maria { "show slave hosts" } else { "show replicas" }).await.unwrap_or_default();
    for r in &r {
        let h = get(r, &["host"]);
        if !h.is_empty() {
            let id = Some(get(r, &["replica_uuid", "slave_uuid"])).filter(|i| !i.is_empty());
            f.peers.push((format!("{h}:{}", get(r, &["port"])), id));
        }
    }
    if r.is_empty() || f.peers.is_empty() {
        // report_host is not set: the address the replica connects from, and the port of this server.
        let q = if maria {
            "select host, user from information_schema.processlist where command = 'Binlog Dump'"
        } else {
            "select processlist_host as host, processlist_user as user from performance_schema.threads where processlist_command like 'Binlog Dump%'"
        };
        for r in rows(c, q).await.unwrap_or_default() {
            let h = get(&r, &["host"]);
            let h = h.rsplit_once(':').map_or(h.as_str(), |x| x.0);
            // Proxies that follow changes look like replicas.
            if !h.is_empty() && get(&r, &["user"]) != reader {
                f.peers.push((format!("{h}:{port}"), None));
            }
        }
    }
    Ok(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sv(id: &str, ro: bool, source: Option<&str>, lag_s: u64) -> Option<Facts> {
        let source = source.map(|s| Source { id: s.into(), running: true, ..Default::default() });
        Some(Facts { id: id.into(), read_only: ro, source, lag_ms: Some(lag_s * 1000), ..Default::default() })
    }
    fn go(s: &[Option<Facts>], last: Option<usize>) -> (Option<usize>, Vec<usize>, bool) {
        let d = decide(s, last, &[], &[], 10_000);
        (d.primary, d.reads, d.problem.is_some())
    }

    #[test]
    fn classic_replication() {
        let (a, b, c) = (sv("a", false, None, 0), sv("b", true, Some("a"), 0), sv("c", true, Some("a"), 0));
        assert_eq!(go(&[a.clone(), b.clone(), c.clone()], None), (Some(0), vec![1, 2], false));
        // Replicas without read_only.
        assert_eq!(go(&[sv("b", false, Some("a"), 0), a.clone()], None), (Some(1), vec![0], false));
        // Too far behind; coming back needs more.
        assert_eq!(go(&[a.clone(), sv("b", true, Some("a"), 11)], None).1, [0usize; 0]);
        assert_eq!(go(&[a.clone(), sv("b", true, Some("a"), 8)], None).1, [0usize; 0]);
        assert_eq!(decide(&[a.clone(), sv("b", true, Some("a"), 8)], None, &[1], &[], 10_000).reads, [1]);
        // A replica of a replica: the lag adds up.
        assert_eq!(go(&[a.clone(), sv("b", true, Some("a"), 3), sv("c", true, Some("b"), 1)], None).1, [1, 2]);
        assert_eq!(go(&[a.clone(), sv("b", true, Some("a"), 3), sv("c", true, Some("b"), 3)], None).1, [1]);
        // Replication stopped.
        let mut x = sv("b", true, Some("a"), 0);
        x.as_mut().unwrap().source.as_mut().unwrap().running = false;
        assert_eq!(go(&[a, x], None).1, [0usize; 0]);
    }

    #[test]
    fn failover() {
        let b = sv("b", true, Some("a"), 0);
        // The primary is gone, nobody has taken over yet.
        assert_eq!(go(&[None, b.clone()], Some(0)), (None, vec![], true));
        // An unprotected replica is not a primary just because the primary does not answer.
        assert_eq!(go(&[None, sv("b", false, Some("a"), 0)], Some(0)), (None, vec![], true));
        assert_eq!(go(&[None, sv("b", false, Some("a"), 0), sv("c", false, Some("a"), 0)], Some(0)).0, None);
        // b was promoted, c follows it.
        assert_eq!(
            go(&[None, sv("b", false, None, 0), sv("c", true, Some("b"), 0)], Some(0)),
            (Some(1), vec![2], false)
        );
        // The old primary comes back and is still writable: the one that is followed wins.
        let s = [sv("a", false, None, 0), sv("b", false, None, 0), sv("c", true, Some("b"), 0)];
        assert_eq!(go(&s, Some(1)), (Some(1), vec![2], false));
        assert_eq!(go(&s, None).0, Some(1));
        // Nobody can tell: no guess at the start, no change later.
        assert_eq!(go(&s[..2], None), (None, vec![], true));
        assert_eq!(go(&s[..2], Some(1)).0, Some(1));
        // A planned switch: the primary becomes read-only first.
        assert_eq!(go(&[sv("a", true, None, 0), b.clone()], Some(0)).0, Some(0));
        assert_eq!(go(&[sv("a", true, Some("b"), 0), sv("b", false, None, 0)], Some(0)), (Some(1), vec![0], false));
        // Nothing can be seen at all: change nothing.
        assert_eq!(go(&[None, None], Some(0)), (Some(0), vec![], true));
        assert_eq!(go(&[None, None], None).0, None);
    }

    #[test]
    fn former_primary_is_not_promoted() {
        let go = |s: &[Option<Facts>], stray: &[bool]| decide(s, Some(1), &[], stray, 10_000).primary;
        let (old, new) = (sv("a", false, None, 0), sv("b", false, None, 0));
        let was = [true, false, false];
        assert_eq!(go(&[old.clone(), new.clone(), sv("c", true, Some("b"), 0)], &was), Some(1));
        // The primary cannot be seen, whether or not its replica can.
        assert_eq!(go(&[old.clone(), None, sv("c", true, Some("b"), 0)], &was), None);
        assert_eq!(go(&[old.clone(), None, None], &was), None);
        // During a planned switch the primary is read-only for a moment.
        assert_eq!(go(&[old.clone(), sv("b", true, None, 0), sv("c", true, Some("b"), 0)], &was), Some(1));
        // Really promoted: others follow it, or it was a replica before.
        assert_eq!(go(&[old.clone(), None, sv("c", true, Some("a"), 0)], &was), Some(0));
        assert_eq!(go(&[old, None], &[false, false]), Some(0));
    }

    #[test]
    fn circular_replication() {
        let s = [sv("a", false, Some("b"), 0), sv("b", false, Some("a"), 0)];
        assert_eq!(go(&s, None).0, Some(0));
        assert_eq!(go(&s, Some(1)).0, Some(1));
        // Usually only one of them is writable.
        assert_eq!(go(&[sv("a", true, Some("b"), 0), s[1].clone()], None), (Some(1), vec![0], false));
    }

    #[test]
    fn group_replication_and_galera() {
        let gr = |state: &str, role: &str, ro| {
            Some(Facts {
                member: Some((state.into(), role.into())),
                read_only: ro,
                lag_ms: Some(0),
                ..Default::default()
            })
        };
        let s = [gr("ONLINE", "SECONDARY", true), gr("ONLINE", "PRIMARY", false), gr("RECOVERING", "SECONDARY", true)];
        assert_eq!(go(&s, None), (Some(1), vec![0], false));
        assert_eq!(go(&[gr("NO MAJORITY", "PRIMARY", false)], None), (None, vec![], true));
        // Several primaries: stay with one.
        let s = [gr("ONLINE", "PRIMARY", false), gr("ONLINE", "PRIMARY", false)];
        assert_eq!((go(&s, None), go(&s, Some(1))), ((Some(0), vec![1], false), (Some(1), vec![0], false)));
        let ga = |ok| Some(Facts { galera: Some(ok), lag_ms: Some(0), ..Default::default() });
        assert_eq!(go(&[ga(false), ga(true), ga(true)], Some(0)), (Some(1), vec![2], false));
        assert_eq!(go(&[ga(false), None], Some(0)), (None, vec![], true));
    }
}
