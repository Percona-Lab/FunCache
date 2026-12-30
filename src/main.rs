//! FunCache: a caching proxy for MySQL.

// Nested conditions often read better here; `No::NoRule` is a reason, not a stutter.
#![allow(clippy::collapsible_if, clippy::enum_variant_names, clippy::drop_non_drop)]

mod admin;
mod app;
mod cache;
mod config;
mod mysql;
mod policy;
mod prefetch;
mod report;
mod sql;
mod stats;
mod tenants;
mod topology;

use anyhow::{Context, Result, bail};
use app::App;
use clap::{Args, Parser, Subcommand};
use serde_json::{Value, json};
use std::io::{Read, Write};
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use tokio::net::TcpListener;

#[derive(Parser)]
#[command(version, about = "Caching proxy for MySQL")]
struct Cli {
    /// Admin address of a running proxy, for the commands that talk to one
    #[arg(long, global = true, env = "FUNCACHE_ADMIN", default_value = "127.0.0.1:3380")]
    admin: String,
    #[arg(long, global = true, env = "FUNCACHE_TOKEN", hide_env_values = true)]
    token: Option<String>,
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
    },
    /// Show the state of a proxy
    Status,
    /// Compare the server groups: load, savings and what they use of memory, storage and connections
    Groups {
        #[arg(long)]
        json: bool,
    },
    /// Compare the users in the same way, if they are tenants (tenants.by = "user")
    Users {
        #[arg(long)]
        json: bool,
    },
    /// Show the database servers with their role, lag and sessions
    Servers {
        #[arg(long)]
        json: bool,
    },
    /// Is the cache worth it, and what could be better?
    Report {
        /// Look at the last 10m, 1h, 1d, ...; without it, everything since the proxy started
        #[arg(long)]
        since: Option<String>,
        #[arg(long)]
        json: bool,
    },
    /// Show query patterns with their statistics
    Queries {
        /// load (time on the server), calls, repeat (what caching could save), hits, saved or refresh (wasted refreshes)
        #[arg(long, default_value = "load")]
        sort: String,
        #[arg(long, default_value_t = 20)]
        limit: usize,
        /// Add up all proxies that share the state
        #[arg(long)]
        all_nodes: bool,
        #[arg(long)]
        json: bool,
    },
    /// Show the caching rules
    Rules,
    /// Set a rule
    #[command(subcommand)]
    Set(Set),
    /// Remove a rule
    #[command(subcommand)]
    Unset(Unset),
    /// Discard cached results on all proxies
    Flush(Flush),
}

#[derive(Subcommand)]
enum Set {
    /// Cache all queries of a user
    User {
        name: String,
        /// For example 500ms, 10s, 5m; 0 = never
        #[arg(long)]
        ttl: Option<String>,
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
        /// Limit query rules and comments too
        #[arg(long)]
        hard: bool,
    },
    /// Cache a query pattern
    Query {
        id: String,
        #[arg(long)]
        ttl: String,
        #[arg(long)]
        prefetch: Option<bool>,
    },
}

#[derive(Subcommand)]
enum Unset {
    User { name: String },
    Table { name: String },
    Query { id: String },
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
    let cli = Cli::parse();
    if let Cmd::Serve { config } = &cli.cmd {
        let filter = tracing_subscriber::EnvFilter::try_from_env("FUNCACHE_LOG").unwrap_or_else(|_| "info".into());
        tracing_subscriber::fmt().with_env_filter(filter).with_writer(std::io::stderr).init();
        let cfg = match config {
            Some(p) => config::Config::load(p)?,
            None => Default::default(),
        };
        let mut b = tokio::runtime::Builder::new_multi_thread();
        if cfg.threads > 0 {
            b.worker_threads(cfg.threads);
        }
        return b.enable_all().build()?.block_on(serve(cfg));
    }
    ctl(&cli)
}

async fn serve(cfg: config::Config) -> Result<()> {
    let common = Arc::new(app::Common::new(cfg)?);
    let mut groups = vec![];
    let mut ports = vec![];
    for g in common.cfg.groups() {
        let name = g.cluster.clone();
        let app = Arc::new(App::new(&common, g).with_context(|| format!("server group {name}"))?);
        app.load_rules().await?;
        for (addr, reads) in [(Some(&app.cfg.listen), false), (app.cfg.reads.listen.as_ref(), true)] {
            let Some(addr) = addr else { continue };
            let l = TcpListener::bind(addr).await.with_context(|| format!("listening on {addr}"))?;
            ports.push((l, app.clone(), reads));
        }
        groups.push(app);
    }
    let admin = &common.cfg.admin.listen;
    let adm = TcpListener::bind(admin).await.with_context(|| format!("listening on {admin}"))?;
    for app in &groups {
        app::start_tasks(app);
        // With monitoring, that finds out more.
        if !app.backend.servers.monitored() {
            let app = app.clone();
            tokio::spawn(async move {
                let r = match app.backend.servers.primary(Default::default()).await {
                    Ok(s) => app.backend.info(&s).await.map(drop),
                    Err(e) => Err(e),
                };
                if let Err(e) = r {
                    tracing::warn!("{e:#}; will keep trying");
                }
            });
        }
        let reads = app.cfg.reads.listen.as_ref().map(|l| format!(", reads on {l}")).unwrap_or_default();
        tracing::info!("server group {}: MySQL on {}{reads}", app.cfg.cluster, app.cfg.listen);
    }
    tracing::info!("node {}, admin on {admin}", common.node);
    for (l, app, reads) in ports {
        tokio::spawn(accept(l, app, reads));
    }
    let r = admin::router(groups.clone());
    tokio::spawn(async move { axum::serve(adm, r).await });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    tokio::select! {
        _ = term.recv() => {}
        _ = tokio::signal::ctrl_c() => {}
    }
    tracing::info!("stopping");
    for app in &groups {
        if let Some(s) = &app.state {
            let _ = s.forget_node(&app.node).await;
        }
    }
    Ok(())
}

async fn accept(l: TcpListener, app: Arc<App>, reads: bool) {
    loop {
        match l.accept().await {
            Ok((s, _)) => {
                let app = app.clone();
                stats::inc(&app.reg.t().connections);
                stats::inc(&app.reg.open);
                stats::inc(&app.common.open);
                tokio::spawn(async move {
                    // Counts down even if the session panics.
                    struct Open(Arc<App>);
                    impl Drop for Open {
                        fn drop(&mut self) {
                            self.0.reg.open.fetch_sub(1, Relaxed);
                            self.0.common.open.fetch_sub(1, Relaxed);
                        }
                    }
                    let open = Open(app);
                    mysql::session::serve(open.0.clone(), s, reads).await;
                });
            }
            Err(e) => {
                // Typically out of file descriptors.
                tracing::warn!("accept: {e}");
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
            }
        }
    }
}

fn ctl(cli: &Cli) -> Result<()> {
    let enc = |s: &str| {
        s.bytes()
            .map(|b| {
                if b.is_ascii_alphanumeric() || b"-_.".contains(&b) {
                    (b as char).to_string()
                } else {
                    format!("%{b:02X}")
                }
            })
            .collect::<String>()
    };
    let call = |m: &str, p: &str, b: Option<Value>| {
        let g = cli
            .server_group
            .as_ref()
            .map(|g| format!("{}server_group={}", if p.contains('?') { '&' } else { '?' }, enc(g)));
        http(&cli.admin, cli.token.as_deref(), m, &format!("{p}{}", g.unwrap_or_default()), b)
    };
    let show = |v: Value| -> Result<()> {
        println!("{}", serde_json::to_string_pretty(&v)?);
        Ok(())
    };
    let done = |v: Result<Value>| v.map(|_| println!("ok"));
    match &cli.cmd {
        Cmd::Serve { .. } => unreachable!(),
        Cmd::Status => show(call("GET", "/v1/status", None)?),
        Cmd::Groups { json } | Cmd::Users { json } | Cmd::Servers { json } => {
            let (path, users) = match cli.cmd {
                Cmd::Groups { .. } => ("/v1/groups", false),
                Cmd::Users { .. } => ("/v1/users", true),
                _ => ("/v1/servers", false),
            };
            let v = call("GET", path, None)?;
            if *json {
                return show(v);
            }
            print!("{}", if path == "/v1/servers" { report::servers_text(&v) } else { report::usage_text(&v, users) });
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
        Cmd::Rules => show(call("GET", "/v1/rules", None)?),
        Cmd::Queries { sort, limit, all_nodes, json } => {
            let v = call("GET", &format!("/v1/queries?sort={}&limit={limit}&all_nodes={all_nodes}", enc(sort)), None)?;
            if *json {
                return show(v);
            }
            print!("{}", report::queries_text(&v));
            Ok(())
        }
        Cmd::Set(s) => done(match s {
            Set::User { name, ttl, group, in_transaction, ignore_comments } => call(
                "PUT",
                &format!("/v1/rules/users/{}", enc(name)),
                Some(
                    json!({ "ttl": ttl, "group": group, "in_transaction": in_transaction, "ignore_comments": ignore_comments }),
                ),
            ),
            Set::Table { name, ttl, hard } => {
                call("PUT", &format!("/v1/rules/tables/{}", enc(name)), Some(json!({ "ttl": ttl, "hard": hard })))
            }
            Set::Query { id, ttl, prefetch } => call(
                "PUT",
                &format!("/v1/rules/queries/{}", enc(id)),
                Some(json!({ "ttl": ttl, "prefetch": prefetch })),
            ),
        }),
        Cmd::Unset(u) => done(match u {
            Unset::User { name } => call("DELETE", &format!("/v1/rules/users/{}", enc(name)), None),
            Unset::Table { name } => call("DELETE", &format!("/v1/rules/tables/{}", enc(name)), None),
            Unset::Query { id } => call("DELETE", &format!("/v1/rules/queries/{}", enc(id)), None),
        }),
        Cmd::Flush(f) => {
            done(call("POST", "/v1/flush", Some(json!({ "all": f.all, "table": f.table, "query": f.query }))))
        }
    }
}

/// A plain HTTP/1.0 request; enough for our own admin interface.
fn http(addr: &str, token: Option<&str>, method: &str, path: &str, body: Option<Value>) -> Result<Value> {
    let mut s = std::net::TcpStream::connect(addr).with_context(|| format!("connecting to the proxy at {addr}"))?;
    let b = body.map(|b| b.to_string()).unwrap_or_default();
    let auth = token.map(|t| format!("Authorization: Bearer {t}\r\n")).unwrap_or_default();
    write!(
        s,
        "{method} {path} HTTP/1.0\r\nHost: {addr}\r\n{auth}Content-Type: application/json\r\nContent-Length: {}\r\n\r\n{b}",
        b.len()
    )?;
    let mut r = String::new();
    s.read_to_string(&mut r)?;
    let (head, body) = r.split_once("\r\n\r\n").context("bad answer")?;
    let v: Value = serde_json::from_str(body).unwrap_or(Value::String(body.into()));
    if !head.split(' ').nth(1).is_some_and(|c| c.starts_with('2')) {
        bail!("{}", v["error"].as_str().or(v.as_str()).unwrap_or(head));
    }
    Ok(v)
}
