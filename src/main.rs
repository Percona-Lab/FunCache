//! FunCache: a caching proxy for MySQL.

// Nested conditions often read better here; `No::NoRule` is a reason, not a stutter.
#![allow(clippy::collapsible_if, clippy::enum_variant_names, clippy::drop_non_drop)]

mod admin;
mod app;
mod binlog;
mod cache;
mod config;
mod dbload;
mod drain;
mod elsewhere;
mod health;
mod https;
mod invalidate;
mod keys;
mod limit;
mod limiter;
mod live;
mod log;
mod mcp;
mod memory;
mod mirror;
mod mongo;
mod mysql;
mod names;
mod net;
mod owned;
mod pack;
mod pgsql;
mod policy;
mod prefetch;
mod query;
mod reload;
mod report;
mod rows;
mod secrets;
mod shared;
mod sharing;
mod sql;
mod state;
mod stats;
mod tenants;
mod topology;
mod trace;
mod transfer;
mod usage;
mod version;
#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
mod writer;

use anyhow::{Context, Result, bail};
use clap::{Args, Parser, Subcommand};
use futures_util::future::OptionFuture;
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::sync::Arc;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(version = version::FULL, about = "Caching proxy for MySQL, MariaDB, PostgreSQL and MongoDB")]
struct Cli {
    /// Admin address of a running proxy, for the commands that talk to one; https://host:port if it has admin.tls
    #[arg(long, global = true, env = "FUNCACHE_ADMIN", default_value = "127.0.0.1:3380")]
    admin: String,
    #[arg(long, global = true, env = "FUNCACHE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Who has signed the certificate of the proxy: a file. Without it, whom this system trusts
    #[arg(long, global = true, env = "FUNCACHE_CA")]
    ca: Option<String>,
    /// Which server group, if the proxy has several
    #[arg(short = 'g', long, global = true, env = "FUNCACHE_SERVER_GROUP")]
    server_group: Option<String>,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the proxy
    Serve {
        #[arg(short, long)]
        config: Option<String>,
        /// Instead of name in the configuration, which several proxies can share then
        #[arg(long)]
        name: Option<String>,
        /// The same as skip_invalid_groups = true in the configuration. Older versions ignore the variable
        #[arg(long, env = "FUNCACHE_SKIP_INVALID_GROUPS", value_parser = clap::builder::BoolishValueParser::new())]
        skip_invalid_groups: bool,
    },
    /// Run only a cache node: keep results in memory for the proxies ([node] and [fdb] in the configuration)
    Node {
        #[arg(short, long)]
        config: String,
        /// Instead of node.name in the configuration, which several nodes can share then
        #[arg(long)]
        node_name: Option<String>,
        /// Instead of node.address in the configuration
        #[arg(long)]
        node_address: Option<String>,
        /// The same as skip_invalid_groups = true in the configuration. Older versions ignore the variable
        #[arg(long, env = "FUNCACHE_SKIP_INVALID_GROUPS", value_parser = clap::builder::BoolishValueParser::new())]
        skip_invalid_groups: bool,
    },
    /// Say whether a configuration file is valid, without opening ports or connecting to anything
    Check {
        #[arg(short, long)]
        config: String,
    },
    /// Read the configuration file again and apply what has changed, without ending connections
    Reload,
    /// Show what the log has, or change it until the next restart, such as `funcache log info,funcache=debug`
    Log { filter: Option<String> },
    /// Show the state of a proxy
    Status,
    /// The same for programs: a form that stays, and problems with codes
    State,
    /// Compare the server groups: load, savings and what they use of memory, storage and connections
    Groups {
        #[arg(long)]
        json: bool,
    },
    /// Compare the users in the server groups in the same way
    Users {
        #[arg(long)]
        json: bool,
    },
    /// What server groups and users have used, by hour or in total
    Usage {
        /// For example 6h, 7d, 30d
        #[arg(long, default_value = "24h")]
        since: String,
        /// One line per hour
        #[arg(long)]
        hours: bool,
        /// One line per user instead of server group
        #[arg(long)]
        users: bool,
        /// Only this user
        #[arg(long)]
        user: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Refuse a user, or everyone in the server group, and end their sessions, on all proxies
    Suspend(Whom),
    /// Let them in again
    Resume(Whom),
    /// Show the database servers with their role, lag and sessions
    Servers {
        #[arg(long)]
        json: bool,
    },
    /// Changes in the database: are they followed, and which tables make cached results useless?
    Changes {
        #[arg(long)]
        json: bool,
    },
    /// Is the cache worth it, and what could be better?
    Report {
        /// Look at the last 10m, 1h, ...; "start" = everything since the proxy started. Default: the last day
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Record what happens to queries for a while, into a file for finding out what the cache could do better
    #[command(
        long_about = "Record what happens to queries for a while, into a file for finding out what the cache could do better: \
        why queries were not answered from the cache, what clients waited for, and what was done in vain. The file has the texts of \
        queries without values, names of tables and users, settings and statistics; no values, results, accounts or addresses. \
        Queries are not held up; memory for up to 100 MB is used meanwhile"
    )]
    Capture {
        /// How long, for example 5m or 1h (at most 24h)
        #[arg(long = "for", default_value = "5m")]
        time: String,
        /// Where to: a new file
        #[arg(short, long, default_value = "funcache-capture.gz")]
        output: String,
        /// Only hashes instead of texts of queries and names of tables and users
        #[arg(long)]
        no_names: bool,
    },
    /// Show query patterns with their statistics
    Queries {
        /// load (time on the server), calls, repeat (what caching could save), hits, saved or refresh (wasted refreshes)
        #[arg(long, default_value = "load")]
        sort: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Look at the last 10m, 1h, ...; "start" = everything since the proxy started. Default: the last day
        #[arg(long, conflicts_with = "all_nodes")]
        since: Option<String>,
        /// Add up all proxies that share the state, since their start
        #[arg(long)]
        all_nodes: bool,
        #[arg(long)]
        json: bool,
    },
    /// Copies of SELECTs that also run on another server ([mirror] in the configuration): show how they do, or change
    /// what is sent. Changes are for this proxy, until it is started again
    Mirror {
        #[arg(value_parser = ["on", "off"])]
        switch: Option<String>,
        /// 10 = every tenth query, 300 = each three times
        #[arg(long)]
        percent: Option<u32>,
        /// all, or misses: only what runs on the database
        #[arg(long, value_parser = ["all", "misses"])]
        queries: Option<String>,
        /// Send BEGIN and COMMIT too (true), or run each query by itself (false)
        #[arg(long)]
        transactions: Option<bool>,
        #[arg(long)]
        json: bool,
    },
    /// Show the caching rules
    Rules,
    /// Set a rule
    Set(Change<Set>),
    /// Remove a rule
    Unset(Change<Unset>),
    /// Write rules, limits and their owners as JSON: of one server group, or of all
    Export {
        #[command(flatten)]
        db: Direct,
    },
    /// Read them again, from a file or `-`. Rules with the same names are replaced, others stay
    Import { file: String },
    /// Remove everything that FoundationDB has of a server group which is no longer there (--server-group)
    Purge {
        /// Of all server groups and cache nodes. Needs --cluster-file
        #[arg(long, requires = "cluster_file")]
        everything: bool,
        #[command(flatten)]
        db: Direct,
    },
    /// Discard cached results on all proxies
    Flush(Flush),
    /// Would this statement be cached, and why not?
    Explain {
        sql: String,
        /// The MySQL user that runs it
        #[arg(long)]
        user: Option<String>,
        /// Its default schema
        #[arg(long)]
        database: Option<String>,
        /// What the connection has set with @sqlcache (PostgreSQL: sqlcache.hint), such as "ttl=30s"
        #[arg(long)]
        session: Option<String>,
    },
    /// Model Context Protocol on standard input and output, for AI assistants. The proxy itself has the same at /mcp
    Mcp {
        /// Without the tools that change something
        #[arg(long)]
        read_only: bool,
    },
}

#[derive(Args)]
#[group(required = true)]
struct Whom {
    user: Option<String>,
    /// The whole server group
    #[arg(long)]
    everyone: bool,
}

#[derive(Subcommand)]
enum Set {
    /// Cache all queries of a user
    User {
        name: String,
        /// For example 500ms, 10s, 5m; 0 = never
        #[arg(long)]
        ttl: Option<String>,
        /// Up to this age, use results although the data has changed (needs [invalidation])
        #[arg(long)]
        min_ttl: Option<String>,
        /// Share results with other users of this group
        #[arg(long)]
        group: Option<String>,
        /// never or until_write
        #[arg(long)]
        in_transaction: Option<String>,
        /// Do not obey cache comments in this user's queries
        #[arg(long)]
        ignore_comments: bool,
    },
    /// Say how old data of a table may be
    Table {
        /// db.table, db.* or *
        name: String,
        #[arg(long)]
        ttl: String,
        /// Up to this age, use results although the data has changed (needs [invalidation])
        #[arg(long)]
        min_ttl: Option<String>,
        /// Limit query rules and comments too
        #[arg(long)]
        hard: bool,
    },
    /// Limit the server group, or one user in it, on all proxies at once. What is not named stays as it is;
    /// 0 = no limit, default = as configured
    Quota {
        /// This user; '*' = every user, each on its own. Without it, the group as a whole
        #[arg(long)]
        user: Option<String>,
        #[command(flatten)]
        limits: Box<Limits>,
    },
    /// Cache, block or limit a query pattern; what is not given stays as it is
    #[command(group(clap::ArgGroup::new("which").required(true).args(["id", "sql"])))]
    Query {
        id: Option<String>,
        /// The text of such a query, instead of the id
        #[arg(long)]
        sql: Option<String>,
        /// Where it runs
        #[arg(long, requires = "sql")]
        database: Option<String>,
        #[command(flatten)]
        rule: Box<PatternRule>,
    },
}

/// "default" takes back what was set.
#[derive(clap::Args, serde::Serialize)]
struct PatternRule {
    /// Cache results for this long; 0 = never cache
    #[arg(long)]
    ttl: Option<String>,
    /// Up to this age, use results although the data has changed (needs [invalidation])
    #[arg(long)]
    min_ttl: Option<String>,
    #[arg(long)]
    prefetch: Option<String>,
    /// true = do not run it: clients get an error
    #[arg(long)]
    blocked: Option<String>,
    /// What the error says, for example whom to ask
    #[arg(long)]
    message: Option<String>,
    /// Database: this many at the same time, over all users and proxies. Others wait
    #[arg(long)]
    database_running: Option<String>,
    /// How long they wait before they fail (default 10s); 0s = as long as it takes
    #[arg(long)]
    database_wait: Option<String>,
    /// Longest run time; counts more than all other limits, shorter or longer. 0s = no limit
    #[arg(long)]
    database_timeout: Option<String>,
}

/// A number or text; "default" = as configured.
#[derive(clap::Args, serde::Serialize)]
struct Limits {
    /// Local memory of each proxy, for example 64MB. For a group it is set aside, for a user it is a limit
    #[arg(long)]
    local_size: Option<String>,
    #[arg(long)]
    shared_size: Option<String>,
    #[arg(long)]
    max_connections: Option<String>,
    /// Per second: what the cache does for them. A small answer from local memory is one unit
    #[arg(long)]
    request_units: Option<String>,
    /// Unused units can be saved, up to what is earned in this many seconds
    #[arg(long)]
    burst_seconds: Option<String>,
    /// The most per second while there are savings
    #[arg(long)]
    burst_request_units: Option<String>,
    /// Database: queries at the same time
    #[arg(long)]
    database_running: Option<String>,
    /// Database: queries per second
    #[arg(long)]
    database_queries: Option<String>,
    /// Database: seconds of run time per second; 0.5 = half a query at any time, on average
    #[arg(long)]
    database_time: Option<String>,
    /// The most database queries per second while there are savings
    #[arg(long)]
    burst_database_queries: Option<String>,
    /// The most database time per second while there are savings
    #[arg(long)]
    burst_database_time: Option<String>,
    /// Longest run time of one query, for example 30s. MySQL ends only SELECT, MariaDB every statement
    #[arg(long)]
    database_timeout: Option<String>,
    /// How long queries wait for these limits before they fail, for example 10s; 0 = as long as it takes
    #[arg(long)]
    database_wait: Option<String>,
    /// true: do not enforce the database limits, only count what they would do
    #[arg(long)]
    database_trial: Option<String>,
}

/// Without a proxy.
#[derive(Args)]
struct Direct {
    /// Use FoundationDB directly, with this cluster file, instead of asking a proxy
    #[arg(long)]
    cluster_file: Option<String>,
    /// fdb.prefix of the configuration
    #[arg(long, default_value = "funcache")]
    prefix: String,
}

#[derive(Args)]
struct Change<T: Subcommand> {
    /// Also if the rule is managed by somebody else. Then it lasts until they set it again
    #[arg(long, global = true)]
    force: bool,
    #[command(subcommand)]
    what: T,
}

#[derive(Subcommand)]
enum Unset {
    /// Back to the configured limits
    Quota {
        /// Of this user; without it, of the server group
        #[arg(long)]
        user: Option<String>,
    },
    User {
        name: String,
    },
    Table {
        name: String,
    },
    Query {
        id: String,
    },
}

#[derive(Args)]
#[group(required = true)]
struct Flush {
    #[arg(long)]
    all: bool,
    #[arg(long)]
    table: Option<String>,
    #[arg(long)]
    query: Option<String>,
}

fn main() -> Result<()> {
    let given = |names: &[&str]| std::env::args().skip(1).any(|a| names.contains(&a.as_str()));
    if given(&["--version", "-V"]) && given(&["--json"]) {
        println!("{}", version::json());
        return Ok(());
    }
    // Templates write `NAME=` for what is not set.
    for (name, value) in std::env::vars_os() {
        if value.is_empty() && name.to_string_lossy().starts_with("FUNCACHE_") {
            // There is only one thread so far.
            unsafe { std::env::remove_var(name) };
        }
    }
    let cli = Cli::parse();
    let run = match &cli.cmd {
        Cmd::Serve { config, .. } => Some((config.as_ref(), false)),
        Cmd::Node { config, .. } => Some((Some(config), true)),
        _ => None,
    };
    if let Some((config, only_node)) = run {
        log::start()?;
        let given = match &cli.cmd {
            Cmd::Serve { name, skip_invalid_groups, .. } => {
                reload::Given { name: name.clone(), skip_invalid_groups: *skip_invalid_groups, ..Default::default() }
            }
            Cmd::Node { node_name, node_address, skip_invalid_groups, .. } => {
                let (node_name, node_address) = (node_name.clone(), node_address.clone());
                reload::Given {
                    name: node_name.clone(),
                    node_name,
                    node_address,
                    skip_invalid_groups: *skip_invalid_groups,
                }
            }
            _ => Default::default(),
        };
        let file = config.map(|p| reload::File::read(p, &given)).transpose()?;
        let (cfg, wrong) = match &file {
            Some(f) => f.parse(&config::Situation { node: only_node, ..Default::default() })?,
            None => (config::Config { name: given.name, ..Default::default() }, vec![]),
        };
        let files = raise_file_limit();
        // A client and its server connection.
        if files < 2 * cfg.max_connections as u64 + 100 {
            tracing::warn!(
                "only {files} open files are allowed: too few for max_connections = {}",
                cfg.max_connections
            );
        }
        let mut b = tokio::runtime::Builder::new_multi_thread();
        if cfg.threads > 0 {
            b.worker_threads(cfg.threads);
        }
        let rt = b.enable_all().build()?;
        return rt
            .block_on(async { if only_node { node(cfg, file, wrong).await } else { serve(cfg, file, wrong).await } });
    }
    ctl(&cli)
}

/// Up to what the system allows without special rights. Returns the limit.
fn raise_file_limit() -> u64 {
    unsafe {
        let mut l = libc::rlimit { rlim_cur: 0, rlim_max: 0 };
        if libc::getrlimit(libc::RLIMIT_NOFILE, &mut l) != 0 {
            return u64::MAX;
        }
        let now = l.rlim_cur;
        l.rlim_cur = l.rlim_max;
        if libc::setrlimit(libc::RLIMIT_NOFILE, &l) == 0 { l.rlim_cur } else { now }
    }
}

/// The signals to stop. Made before anything else: the first process of a container does not get them otherwise.
struct Stop(tokio::signal::unix::Signal, tokio::signal::unix::Signal);
impl Stop {
    fn new() -> Result<Self> {
        use tokio::signal::unix::{SignalKind, signal};
        Ok(Stop(signal(SignalKind::terminate())?, signal(SignalKind::interrupt())?))
    }
    async fn wait(&mut self) {
        tokio::select! {
            _ = self.0.recv() => {}
            _ = self.1.recv() => {}
        }
    }
}

async fn node(cfg: config::Config, file: Option<reload::File>, wrong: Vec<config::Wrong>) -> Result<()> {
    let mut stop = Stop::new()?;
    let mut asked = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let health = health::Health::start(&cfg)?;
    let reload = reload::Reloader::new(&cfg, file, wrong, true, health.tls.clone());
    let begin = async {
        let common = app::Common::new(prepared(cfg).await?)?;
        let state = common.state.as_ref().context("fdb.cluster_file is needed: the proxies find the node there")?;
        health.wait_for("joining");
        let n = shared::server::start(&common.cfg, state, &health).await?.context("node.listen is needed")?;
        anyhow::Ok((Arc::new(common), n))
    };
    let (common, n) = tokio::select! {
        r = begin => r?,
        _ = stop.wait() => return Ok(()),
    };
    health.done("starting");
    let _ = common.reload.set(reload.clone());
    reload.start_node(&common);
    let (c, me) = (common.clone(), n.me.clone());
    state::watch(&common, Some(me.clone()));
    let _ = health.metrics.set(Box::new(move || admin::node_metrics(&c, &me.store)));
    let (c, me) = (common.clone(), n.me.clone());
    let _ = health.state.set(Box::new(move || state::show(&c, Some(&me))));
    let c = common.clone();
    tokio::spawn(async move {
        while asked.recv().await.is_some() {
            let _ = reload.reload(&c).await;
        }
    });
    memory::watch(&common, Some(n.me.store.clone()));
    stop.wait().await;
    health.wait_for("stopping");
    // A second signal ends it at once.
    tokio::select! {
        _ = n.leave() => {}
        _ = stop.wait() => {}
    }
    Ok(())
}

/// The configuration with the cluster file to use, and not before there is one.
async fn prepared(mut cfg: config::Config) -> Result<config::Config> {
    let Some(given) = cfg.fdb.cluster_file.clone() else { return Ok(cfg) };
    let mut p = health::Patience::default();
    // Where health checks are asked for, somebody brings the parts in any order, and starts again what ends.
    while cfg.health.listen.is_some()
        && let Err(e) = cache::cluster_file::look(&given)
    {
        p.wait("waiting for FoundationDB", &e).await;
    }
    if let Some(dir) = cfg.fdb.state_dir.clone() {
        let copy = cache::cluster_file::Copy::new(&given, &dir);
        copy.update().with_context(|| format!("copying {given} to fdb.state_dir {dir}"))?;
        cfg.fdb.cluster_file = Some(copy.path());
        tokio::spawn(copy.follow());
    }
    Ok(cfg)
}

async fn serve(cfg: config::Config, file: Option<reload::File>, wrong: Vec<config::Wrong>) -> Result<()> {
    let mut stop = Stop::new()?;
    // From now on it does not end the process.
    let mut asked = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::hangup())?;
    let health = health::Health::start(&cfg)?;
    let proxy = tokio::select! {
        r = start(cfg, file, wrong, &health) => r?,
        _ = stop.wait() => return Ok(()),
    };
    let common = proxy.common.clone();
    tokio::spawn(async move {
        while asked.recv().await.is_some() {
            // It says in the log what comes of it.
            let _ = common.reload.get().unwrap().reload(&common).await;
        }
    });
    let Proxy { common, node } = proxy;
    stop.wait().await;
    tracing::info!("stopping");
    health.wait_for("draining");
    common.ending.stopping.send_replace(true);
    let reload = common.reload.get().unwrap();
    let accepting = reload.ports().await;
    let groups = common.groups.load_full();
    let end = async {
        let leave = OptionFuture::from(node.map(|n| n.leave()));
        tokio::join!(leave, drain::drain(&common, &groups, accepting));
        for app in groups.iter() {
            let _ = tokio::time::timeout(std::time::Duration::from_secs(2), app.account()).await;
            if let Some(s) = &app.state {
                let _ = s.forget_node(&app.node).await;
            }
        }
        if let Some(s) = &common.state {
            let _ = s.free_numbers().await;
        }
    };
    tokio::select! {
        _ = end => {}
        _ = stop.wait() => {}
    }
    Ok(())
}

struct Proxy {
    common: Arc<app::Common>,
    node: Option<shared::server::Node>,
}

async fn start(
    cfg: config::Config,
    file: Option<reload::File>,
    wrong: Vec<config::Wrong>,
    health: &Arc<health::Health>,
) -> Result<Proxy> {
    let reload = reload::Reloader::new(&cfg, file, wrong, false, health.tls.clone());
    let common = Arc::new(app::Common::new(prepared(cfg).await?)?);
    if let Some(c) = &common.cluster {
        c.start().await;
        if c.all().is_empty() && common.cfg.node.listen.is_none() {
            tracing::warn!(
                "there are no cache nodes, so results are not shared: start `funcache node` somewhere (docs/shared-cache.md)"
            );
        }
    }
    let admin = &common.cfg.admin.listen;
    let adm = TcpListener::bind(admin).await.with_context(|| format!("listening on {admin}"))?;
    reload.start(&common).await?;
    tracing::info!("FunCache {}, {} (node {}), admin on {admin}", version::FULL, common.name, common.node);
    let _ = common.reload.set(reload);
    let r = admin::router(&common);
    let adm = https::Listener::new(adm, common.admin_tls.clone());
    tokio::spawn(async move { axum::serve(adm, r).await });
    tokio::spawn(drain::aged(common.clone()));
    let node = match &common.state {
        Some(s) => shared::server::start(&common.cfg, s, health).await?,
        None => None,
    };
    memory::collect_at_most(common.cfg.cache.local_size.0);
    memory::watch(&common, node.as_ref().map(|n| n.me.store.clone()));
    state::watch(&common, None);
    elsewhere::start(&common);
    let all = common.clone();
    let _ = health.metrics.set(Box::new(move || admin::metrics_text(&all.groups.load())));
    health.done("starting");
    Ok(Proxy { common, node })
}

/// Work with FoundationDB without a proxy.
fn direct<T>(file: &str, prefix: &str, f: impl AsyncFnOnce(Arc<cache::fdb::Fdb>) -> Result<T>) -> Result<T> {
    cache::cluster_file::look(file)?;
    let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
    anyhow::ensure!(!prefix.is_empty() && !prefix.contains('/'), "--prefix: not empty, no '/'");
    let s = cache::fdb::Fdb::open(file, prefix, 0, 10_000)?;
    rt.block_on(f(Arc::new(s)))
}

/// A running proxy.
#[derive(Clone, Copy)]
struct At<'a> {
    admin: &'a str,
    token: Option<&'a str>,
    ca: Option<&'a str>,
}

fn ctl(cli: &Cli) -> Result<()> {
    let at = At { admin: &cli.admin, token: cli.token.as_deref(), ca: cli.ca.as_deref() };
    let enc = mcp::encode;
    let call = |m: &str, p: &str, b: Option<Value>| {
        let g = cli
            .server_group
            .as_ref()
            .map(|g| format!("{}server_group={}", if p.contains('?') { '&' } else { '?' }, enc(g)));
        let mut path = format!("{p}{}", g.unwrap_or_default());
        if matches!(&cli.cmd, Cmd::Set(Change { force: true, .. }) | Cmd::Unset(Change { force: true, .. })) {
            path += if path.contains('?') { "&force=true" } else { "?force=true" };
        }
        http(at, m, &path, b)
    };
    let show = |v: Value| -> Result<()> {
        println!("{}", serde_json::to_string_pretty(&v)?);
        Ok(())
    };
    let quota_of = |user: &Option<String>| match user {
        Some(u) => format!("/v1/rules/quota/{}", enc(u)),
        None => "/v1/rules/quota".into(),
    };
    let done = |v: Result<Value>| v.map(|_| println!("ok"));
    match &cli.cmd {
        Cmd::Serve { .. } | Cmd::Node { .. } => unreachable!(),
        Cmd::Reload => show(call("POST", "/v1/reload", None)?),
        Cmd::Log { filter: None } => show(call("GET", "/v1/log", None)?),
        Cmd::Log { filter: Some(f) } => show(call("PATCH", "/v1/log", Some(json!({ "filter": f })))?),
        Cmd::Check { config } => {
            reload::check(config)?;
            println!("{config} is valid");
            Ok(())
        }
        Cmd::State => show(call("GET", "/v1/state", None)?),
        Cmd::Status => show(call("GET", "/v1/status", None)?),
        Cmd::Groups { json } | Cmd::Users { json } | Cmd::Servers { json } | Cmd::Changes { json } => {
            let (path, users) = match cli.cmd {
                Cmd::Groups { .. } => ("/v1/groups", false),
                Cmd::Users { .. } => ("/v1/users", true),
                Cmd::Changes { .. } => ("/v1/changes", false),
                _ => ("/v1/servers", false),
            };
            let v = call("GET", path, None)?;
            if *json {
                return show(v);
            }
            let text = match path {
                "/v1/servers" => report::servers_text(&v),
                "/v1/changes" => report::changes_text(&v),
                _ => report::usage_text(&v, users),
            };
            print!("{text}");
            Ok(())
        }
        Cmd::Usage { since, hours, users, user, json } => {
            let user = user.as_ref().map(|u| format!("&user={}", enc(u))).unwrap_or_default();
            let v = call("GET", &format!("/v1/usage?since={}&hours={hours}&users={users}{user}", enc(since)), None)?;
            if *json {
                return show(v);
            }
            print!("{}", report::used_text(&v));
            Ok(())
        }
        Cmd::Suspend(w) | Cmd::Resume(w) => {
            let v = if matches!(cli.cmd, Cmd::Suspend(_)) { json!(true) } else { Value::Null };
            let set = |v: Value| call("PATCH", &quota_of(&w.user), Some(json!({ "suspended": v })));
            let r = set(v.clone())?;
            // Somebody else's rule says it. This counts more.
            if v.is_null() && r["now"]["suspended"] == true {
                set(json!(false))?;
            }
            println!("ok");
            Ok(())
        }
        Cmd::Report { since, json } => {
            let format = if *json { "json" } else { "text" };
            let since = since.as_ref().map(|s| format!("&since={}", enc(s))).unwrap_or_default();
            match call("GET", &format!("/v1/report?format={format}{since}"), None)? {
                Value::String(s) => print!("{s}"),
                v => show(v)?,
            }
            Ok(())
        }
        Cmd::Capture { time, output, no_names } => {
            let g = cli.server_group.as_ref().map(|g| format!("?server_group={}", enc(g))).unwrap_or_default();
            let data = || http_bytes(at, "GET", &format!("/v1/trace/data{g}"), None);
            capture(&call, &data, time, output, !no_names)
        }
        Cmd::Mirror { switch, percent, queries, transactions, json } => {
            let mut b = serde_json::Map::new();
            switch.iter().for_each(|s| _ = b.insert("on".into(), json!(s == "on")));
            percent.iter().for_each(|p| _ = b.insert("percent".into(), json!(p)));
            queries.iter().for_each(|q| _ = b.insert("queries".into(), json!(q)));
            transactions.iter().for_each(|t| _ = b.insert("transactions".into(), json!(t)));
            let v = match b.is_empty() {
                true => call("GET", "/v1/mirror", None)?,
                false => call("PATCH", "/v1/mirror", Some(b.into()))?,
            };
            if *json {
                return show(v);
            }
            print!("{}", report::mirror_text(&v));
            Ok(())
        }
        Cmd::Export { db } => match &db.cluster_file {
            None => show(call("GET", "/v1/export", None)?),
            Some(f) => show(direct(f, &db.prefix, async |s| {
                let mut all = serde_json::Map::new();
                for g in s.groups().await? {
                    if cli.server_group.as_ref().is_none_or(|x| *x == g) {
                        all.insert(g.clone(), json!({ "rules": s.group(&g).load().await?.0 }));
                    }
                }
                Ok(transfer::file(all))
            })?),
        },
        Cmd::Import { file } => {
            let text = if file == "-" {
                std::io::read_to_string(std::io::stdin())?
            } else {
                std::fs::read_to_string(file).with_context(|| format!("reading {file}"))?
            };
            show(call("POST", "/v1/import", Some(serde_json::from_str(&text).context("expected JSON")?))?)
        }
        Cmd::Purge { everything, db } => {
            let g = cli.server_group.as_deref();
            anyhow::ensure!(*everything != g.is_some(), "say what to remove: --server-group NAME, or --everything");
            let there = match &db.cluster_file {
                Some(f) => direct(f, &db.prefix, async |s| s.purge(g).await)?,
                None => {
                    let b = Some(json!({ "server_group": g }));
                    http(at, "POST", "/v1/purge", b)?["removed"] == true
                }
            };
            println!("{}", if there { "removed" } else { "there was nothing" });
            Ok(())
        }
        Cmd::Rules => show(call("GET", "/v1/rules", None)?),
        Cmd::Queries { sort, limit, since, all_nodes, json } => {
            let since = since.as_ref().map(|s| format!("&since={}", enc(s))).unwrap_or_default();
            let path = format!("/v1/queries?sort={}&limit={limit}&all_nodes={all_nodes}{since}", enc(sort));
            let v = call("GET", &path, None)?;
            if *json {
                return show(v);
            }
            print!("{}", report::queries_text(&v));
            Ok(())
        }
        Cmd::Set(s) => done(match &s.what {
            Set::User { name, ttl, min_ttl, group, in_transaction, ignore_comments } => call(
                "PUT",
                &format!("/v1/rules/users/{}", enc(name)),
                Some(
                    json!({ "ttl": ttl, "min_ttl": min_ttl, "group": group, "in_transaction": in_transaction, "ignore_comments": ignore_comments }),
                ),
            ),
            Set::Table { name, ttl, min_ttl, hard } => call(
                "PUT",
                &format!("/v1/rules/tables/{}", enc(name)),
                Some(json!({ "ttl": ttl, "min_ttl": min_ttl, "hard": hard })),
            ),
            Set::Quota { user, limits } => {
                let mut b = serde_json::Map::new();
                let Value::Object(all) = serde_json::to_value(limits)? else { unreachable!() };
                for (k, v) in all {
                    let Some(v) = v.as_str() else { continue };
                    let text = ["local_size", "shared_size", "database_timeout", "database_wait"].contains(&k.as_str());
                    let v = match v {
                        "default" => Value::Null,
                        v if text => json!(v),
                        // A number, or true and false.
                        v => serde_json::from_str::<Value>(v)
                            .ok()
                            .filter(|x| {
                                x.is_number() && k != "database_trial" || x.is_boolean() && k == "database_trial"
                            })
                            .with_context(|| format!("{k}: not possible: {v}"))?,
                    };
                    b.insert(k, v);
                }
                anyhow::ensure!(!b.is_empty(), "say which limit to change, see --help");
                call("PATCH", &quota_of(user), Some(Value::Object(b)))
            }
            Set::Query { id, sql, database, rule } => {
                let mut b = serde_json::Map::new();
                let Value::Object(all) = serde_json::to_value(rule)? else { unreachable!() };
                for (k, v) in all {
                    let Some(v) = v.as_str() else { continue };
                    let v = match (k.as_str(), v) {
                        (_, "default") => Value::Null,
                        ("prefetch" | "blocked", v) => json!(v.parse::<bool>().with_context(|| format!("{k}: {v}"))?),
                        ("database_running", v) => json!(v.parse::<u64>().with_context(|| format!("{k}: {v}"))?),
                        (_, v) => json!(v),
                    };
                    b.insert(k, v);
                }
                anyhow::ensure!(!b.is_empty(), "say what to set, see --help");
                let path = match (id, sql) {
                    (Some(id), _) => format!("/v1/rules/queries/{}", enc(id)),
                    (None, sql) => {
                        b.insert("sql".into(), json!(sql));
                        b.insert("database".into(), json!(database.as_deref().unwrap_or("")));
                        "/v1/rules/queries".into()
                    }
                };
                call("PATCH", &path, Some(Value::Object(b)))
            }
        }),
        Cmd::Unset(u) => done(match &u.what {
            Unset::Quota { user } => call("DELETE", &quota_of(user), None),
            Unset::User { name } => call("DELETE", &format!("/v1/rules/users/{}", enc(name)), None),
            Unset::Table { name } => call("DELETE", &format!("/v1/rules/tables/{}", enc(name)), None),
            Unset::Query { id } => call("DELETE", &format!("/v1/rules/queries/{}", enc(id)), None),
        }),
        Cmd::Explain { sql, user, database, session } => {
            let b = json!({ "sql": sql, "user": user.clone().unwrap_or_default(), "database": database.clone().unwrap_or_default(), "session": session.clone().unwrap_or_default() });
            show(call("POST", "/v1/explain", Some(b))?)
        }
        Cmd::Mcp { read_only } => mcp::stdio(at, cli.server_group.as_deref(), *read_only),
        Cmd::Flush(f) => {
            done(call("POST", "/v1/flush", Some(json!({ "all": f.all, "table": f.table, "query": f.query }))))
        }
    }
}

/// A plain HTTP/1.0 request; enough for our own admin interface.
type Call<'a> = dyn Fn(&str, &str, Option<Value>) -> Result<Value> + 'a;

/// Record for a while, and put the recording into a file, between what the proxy says before and after.
fn capture(call: &Call, data: &dyn Fn() -> Result<Vec<u8>>, time: &str, output: &str, names: bool) -> Result<()> {
    let seconds = sql::parse_duration_ms(time).with_context(|| format!("bad duration {time:?}"))?.div_ceil(1000);
    let mut f = std::fs::File::create_new(output).with_context(|| format!("creating {output}"))?;
    let section = |when: &str| -> Result<Vec<u8>> {
        let mut gz = flate2::write::GzEncoder::new(vec![], flate2::Compression::new(6));
        let mut put = |name: &str, mut v: Value| {
            without_addresses(&mut v);
            writeln!(gz, "{}", json!([when, name, v]))
        };
        put("about", call("GET", "/v1/trace", None)?)?;
        let status = call("GET", "/v1/status", None)?;
        put(
            "totals",
            json!({ "totals": status["totals"], "local_cache": status["local_cache"], "uptime_s": status["uptime_s"] }),
        )?;
        if names {
            put("status", status)?;
            put("queries", call("GET", "/v1/queries?limit=1000&since=start", None)?)?;
            put("changes", call("GET", "/v1/changes", None)?)?;
            if when == "after" {
                put("report", call("GET", "/v1/report?format=json", None)?)?;
                put("rules", call("GET", "/v1/rules", None)?)?;
                put("servers", call("GET", "/v1/servers", None)?)?;
            }
        }
        Ok(gz.finish()?)
    };
    let r = (|| {
        let before = section("before")?;
        call("POST", "/v1/trace", Some(json!({ "seconds": seconds, "names": names })))?;
        let end = std::time::Instant::now() + std::time::Duration::from_secs(seconds + 30);
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            let s = &call("GET", "/v1/trace", None)?["trace"];
            eprint!(
                "\r{} of {seconds} s, {} events, {} KB   ",
                s["elapsed"],
                s["events"],
                s["bytes"].as_u64().unwrap_or(0) >> 10
            );
            if s["ready"] == true {
                eprintln!();
                break;
            }
            anyhow::ensure!(std::time::Instant::now() < end, "the recording does not end");
        }
        // Three compressed parts one after the other are one valid file.
        f.write_all(&[before, data()?, section("after")?].concat())?;
        anyhow::Ok(())
    })();
    if r.is_err() {
        let _ = std::fs::remove_file(output);
    }
    r?;
    println!("{output}: {} KB. To read it: tools/capture.py {output}", std::fs::metadata(output)?.len() >> 10);
    Ok(())
}
/// What says where the servers are is of no use for the analysis.
fn without_addresses(v: &mut Value) {
    match v {
        Value::Object(o) => {
            for (k, v) in o.iter_mut() {
                if ["address", "configured_as", "node", "host", "source"].contains(&k.as_str()) && v.is_string() {
                    let h = blake3::hash(v.as_str().unwrap_or("").as_bytes()).to_hex();
                    *v = json!(format!("#{}", &h[..8]));
                } else {
                    without_addresses(v);
                }
            }
        }
        Value::Array(a) => a.iter_mut().for_each(without_addresses),
        _ => {}
    }
}

fn http(at: At, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
    let r = http_bytes(at, method, path, body)?;
    let r = String::from_utf8_lossy(&r);
    Ok(serde_json::from_str(&r).unwrap_or(Value::String(r.into_owned())))
}
trait Stream: Read + Write {}
impl<T: Read + Write> Stream for T {}
fn http_bytes(at: At, method: &str, path: &str, body: Option<Value>) -> Result<Vec<u8>> {
    let (tls, addr) = match at.admin.split_once("://") {
        Some((how, a)) => (how == "https", a.trim_end_matches('/')),
        None => (false, at.admin),
    };
    let mut s: Box<dyn Stream> = {
        let s = std::net::TcpStream::connect(addr).with_context(|| format!("connecting to the proxy at {addr}"))?;
        if tls {
            let host = addr.rsplit_once(':').map_or(addr, |a| a.0).trim_matches(['[', ']']);
            let name = rustls::pki_types::ServerName::try_from(host.to_string())?;
            let c = rustls::ClientConnection::new(mysql::tls::client(at.ca)?, name)?;
            Box::new(rustls::StreamOwned::new(c, s))
        } else {
            Box::new(s)
        }
    };
    let b = body.map(|b| b.to_string()).unwrap_or_default();
    let auth = at.token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    write!(
        s,
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
        b.len()
    )?;
    let mut r = vec![];
    let said = s.flush().and_then(|_| s.read_to_end(&mut r));
    said.with_context(|| format!("the proxy at {addr}"))?;
    let at = r
        .windows(4)
        .position(|w| w == b"\r\n\r\n")
        .context("bad answer. Has the proxy admin.tls? Then the address needs https://")?;
    let body = r.split_off(at + 4);
    let head = String::from_utf8_lossy(&r);
    if !head.split(' ').nth(1).is_some_and(|c| c.starts_with('2')) {
        let v: Value = serde_json::from_slice(&body).unwrap_or(Value::String(String::from_utf8_lossy(&body).into()));
        bail!("{}", v["error"].as_str().or(v.as_str()).unwrap_or(&head));
    }
    Ok(body)
}
