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
    let app = Arc::new(App::new(cfg)?);
    app.load_rules().await?;
    let sql = TcpListener::bind(&app.cfg.listen).await.with_context(|| format!("listening on {}", app.cfg.listen))?;
    let adm = TcpListener::bind(&app.cfg.admin.listen)
        .await
        .with_context(|| format!("listening on {}", app.cfg.admin.listen))?;
    app::start_tasks(&app);
    if let Err(e) = app.backend.server().await {
        tracing::warn!("{e:#}; will keep trying");
    }
    tracing::info!("node {} serves MySQL on {}, admin on {}", app.node, app.cfg.listen, app.cfg.admin.listen);
    let r = admin::router(app.clone());
    tokio::spawn(async move { axum::serve(adm, r).await });
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    loop {
        tokio::select! {
            c = sql.accept() => match c {
                Ok((s, _)) => {
                    let app = app.clone();
                    let t = app.reg.t();
                    stats::inc(&t.connections);
                    stats::inc(&app.reg.open);
                    tokio::spawn(async move {
                        // Counts down even if the session panics.
                        struct Open(Arc<App>);
                        impl Drop for Open {
                            fn drop(&mut self) {
                                self.0.reg.open.fetch_sub(1, Relaxed);
                            }
                        }
                        let open = Open(app);
                        mysql::session::serve(open.0.clone(), s).await;
                    });
                }
                Err(e) => {
                    // Typically out of file descriptors.
                    tracing::warn!("accept: {e}");
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                }
            },
            _ = term.recv() => break,
            _ = tokio::signal::ctrl_c() => break,
        }
    }
    tracing::info!("stopping");
    if let Some(s) = &app.state {
        let _ = s.forget_node(&app.node).await;
    }
    Ok(())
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
    let call = |m: &str, p: &str, b: Option<Value>| http(&cli.admin, cli.token.as_deref(), m, p, b);
    let show = |v: Value| -> Result<()> {
        println!("{}", serde_json::to_string_pretty(&v)?);
        Ok(())
    };
    let done = |v: Result<Value>| v.map(|_| println!("ok"));
    match &cli.cmd {
        Cmd::Serve { .. } => unreachable!(),
        Cmd::Status => show(call("GET", "/v1/status", None)?),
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
