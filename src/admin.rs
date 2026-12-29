//! HTTP interface for operators: status, query statistics, rules, flushes, Prometheus metrics.

use crate::app::{App, NodeInfo};
use crate::policy::{Change, No, QueryRule, TableRule, UserRule};
use crate::report::{self, pct};
use crate::stats::{self, BUCKETS_US, HistCounts, Row, SOURCE_NAMES, now_ms};
use anyhow::Result;
use axum::extract::{Path, Query, Request, State};
use axum::http::{StatusCode, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post, put};
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;

struct Fail(StatusCode, String);
impl IntoResponse for Fail {
    fn into_response(self) -> Response {
        (self.0, Json(json!({ "error": self.1 }))).into_response()
    }
}
impl From<anyhow::Error> for Fail {
    fn from(e: anyhow::Error) -> Self {
        Fail(StatusCode::BAD_REQUEST, format!("{e:#}"))
    }
}
type Out = Result<Json<Value>, Fail>;
type S = State<Arc<App>>;

pub fn router(app: Arc<App>) -> Router {
    Router::new()
        .route("/metrics", get(metrics))
        .route("/v1/status", get(status))
        .route("/v1/queries", get(queries))
        .route("/v1/report", get(show_report))
        .route("/v1/rules", get(rules))
        .route("/v1/rules/users/{name}", put(put_user).delete(del_user))
        .route("/v1/rules/tables/{name}", put(put_table).delete(del_table))
        .route("/v1/rules/queries/{id}", put(put_query).delete(del_query))
        .route("/v1/flush", post(flush))
        .layer(from_fn_with_state(app.clone(), auth))
        .with_state(app)
}

async fn auth(State(app): S, req: Request, next: Next) -> Response {
    if let Some(t) = &app.cfg.admin.token {
        let given = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        // Compare hashes, so timing says nothing about the token.
        if given.map(|g| blake3::hash(g.as_bytes())) != Some(blake3::hash(t.as_bytes())) {
            return Fail(StatusCode::UNAUTHORIZED, "missing or wrong token".into()).into_response();
        }
    } else if req.headers().contains_key(header::ORIGIN) {
        // Without a token, do not let web pages in a local browser use the interface.
        return Fail(StatusCode::FORBIDDEN, "requests from browsers need a token".into()).into_response();
    }
    next.run(req).await
}

async fn status(State(a): S) -> Out {
    let mut nodes: Vec<NodeInfo> = vec![];
    let mut state = "none";
    if let Some(s) = &a.state {
        match s.nodes().await {
            Ok(n) => {
                state = "ok";
                nodes = n
                    .iter()
                    .filter_map(|n| serde_json::from_slice(n).ok())
                    .filter(|n: &NodeInfo| n.seen + 30_000 > now_ms())
                    .collect();
            }
            Err(_) => state = "unavailable",
        }
    }
    let info = a.backend.info.load();
    Ok(Json(json!({
        "node": a.node,
        "version": env!("CARGO_PKG_VERSION"),
        "uptime_s": (now_ms() - a.started) / 1000,
        "backend": { "address": a.cfg.backend.address, "version": info.as_ref().map(|i| i.version.clone()), "idle_pooled": a.backend.idle_len() },
        "local_cache": { "entries": a.local.map.len(), "bytes": a.local.map.weight(), "max_bytes": a.local.map.capacity() },
        "shared_cache": a.shared.as_ref().map(|s| json!({
            "available": !s.down.load(Relaxed), "bytes": s.bytes.load(Relaxed),
            "max_bytes": a.cfg.fdb.max_size.0, "full": s.full.load(Relaxed) })),
        "shared_state": state,
        "running_queries_shared_by_clients": a.local.flights.len(),
        "totals": totals(&a),
        "nodes": nodes,
    })))
}

/// The names used by `not_cached` and `bytes` are filled in, so that nobody needs to know the order.
fn totals(a: &App) -> Value {
    let t = a.reg.stripes.totals();
    let mut v = serde_json::to_value(t).unwrap_or_default();
    let named = |names: Vec<String>, x: &[u64]| -> Value {
        names
            .into_iter()
            .zip(x)
            .filter(|(_, n)| **n > 0)
            .map(|(k, n)| (k, json!(n)))
            .collect::<serde_json::Map<_, _>>()
            .into()
    };
    let reasons = || No::ALL.iter().map(|n| n.name()).collect::<Vec<_>>();
    v["bytes"] = named(SOURCE_NAMES.map(String::from).to_vec(), &t.bytes);
    v["not_cached"] = named(reasons(), &t.not_cached);
    v["not_cached_us"] = named(reasons(), &t.not_cached_us);
    v["connections_open"] = json!(a.reg.open.load(Relaxed));
    v["backend_connects"] = json!(a.backend.connects.load(Relaxed));
    v
}

#[derive(Deserialize)]
struct AskReport {
    since: Option<String>,
    #[serde(default)]
    format: String,
}
async fn show_report(State(a): S, Query(q): Query<AskReport>) -> Result<Response, Fail> {
    let since = match q.since.as_deref().map(|s| crate::sql::parse_duration_ms(s).filter(|m| *m > 0).ok_or(s)) {
        Some(Err(s)) => return Err(Fail(StatusCode::BAD_REQUEST, format!("bad duration {s:?}"))),
        Some(Ok(ms)) => Some(ms),
        None => None,
    };
    let r = report::build(&a, since)?;
    Ok(if q.format == "text" { r.text().into_response() } else { Json(r).into_response() })
}

#[derive(Deserialize)]
#[serde(default)]
struct Ask {
    /// load (time on the server), calls, repeat, hits, saved, refresh
    sort: String,
    limit: usize,
    /// Add up all proxies.
    all_nodes: bool,
}
impl Default for Ask {
    fn default() -> Self {
        Ask { sort: "load".into(), limit: 50, all_nodes: false }
    }
}

#[derive(Serialize)]
struct Report {
    #[serde(flatten)]
    row: Row,
    hit_pct: f64,
    avg_ms: f64,
    /// Server time that the cache avoided, less what refreshes added.
    saved_ms: f64,
    /// Share of calls that a cache with a TTL of 1s / 10s / 1m / 10m would answer.
    would_hit_pct: Option<[f64; 4]>,
    /// How many of these answers would be outdated.
    outdated_pct: [Option<f64>; 4],
    /// Server time that a cache could have saved with a 10 s TTL, roughly.
    could_save_ms: f64,
    rule: Option<Value>,
}

fn row_report(r: Row, a: &App) -> Report {
    let c = &r.c;
    let avg_ms = if c.backend_calls == 0 { 0.0 } else { c.backend_us as f64 / c.backend_calls as f64 / 1000.0 };
    Report {
        hit_pct: pct(c.hits(), c.calls),
        avg_ms: (avg_ms * 1000.0).round() / 1000.0,
        saved_ms: c.net_us() as f64 / 1000.0,
        would_hit_pct: (c.sampled > 0).then(|| c.would_hit.map(|x| pct(x, c.sampled))),
        outdated_pct: std::array::from_fn(|i| (c.checked[i] > 0).then(|| pct(c.outdated[i], c.checked[i]))),
        could_save_ms: (c.backend_us as f64 / 1000.0 * pct(c.would_hit[1], c.sampled) / 100.0).round(),
        rule: a.policy.load().rules.queries.get(&r.id).and_then(|q| serde_json::to_value(q).ok()),
        row: r,
    }
}

async fn queries(State(a): S, Query(q): Query<Ask>) -> Out {
    let mut rows: Vec<Row> = a.reg.digests.iter().map(|d| d.row()).collect();
    if let Some(s) = a.state.as_ref().filter(|_| q.all_nodes) {
        // This node's own numbers were published too, slightly older; the published ones are used for all.
        let mut m: HashMap<String, Row> = HashMap::new();
        for r in s.node_stats().await?.iter().filter_map(|b| serde_json::from_slice::<Row>(b).ok()) {
            match m.get_mut(&r.id) {
                Some(x) => x.merge(&r),
                None => drop(m.insert(r.id.clone(), r)),
            }
        }
        rows = m.into_values().collect();
    }
    let mut out: Vec<Report> = rows.into_iter().map(|r| row_report(r, &a)).collect();
    let by: fn(&Report) -> f64 = match q.sort.as_str() {
        "load" => |r| r.row.c.backend_us as f64,
        "calls" => |r| r.row.c.calls as f64,
        "repeat" => |r| r.could_save_ms,
        "hits" => |r| r.hit_pct,
        "saved" => |r| r.saved_ms,
        "refresh" => |r| r.row.c.refresh_unused_us as f64,
        _ => return Err(Fail(StatusCode::BAD_REQUEST, "sort by load, calls, repeat, hits, saved or refresh".into())),
    };
    out.sort_by(|x, y| by(y).total_cmp(&by(x)));
    out.truncate(q.limit);
    Ok(Json(serde_json::to_value(out).unwrap_or_default()))
}

async fn rules(State(a): S) -> Out {
    let p = a.policy.load();
    Ok(Json(json!({ "rules": p.rules, "flushes": p.flushes })))
}

async fn change(a: &App, c: Change) -> Out {
    a.change(vec![c]).await?;
    Ok(Json(json!({ "ok": true })))
}
async fn put_user(State(a): S, Path(n): Path<String>, Json(r): Json<UserRule>) -> Out {
    change(&a, Change::User(n, Some(r))).await
}
async fn del_user(State(a): S, Path(n): Path<String>) -> Out {
    change(&a, Change::User(n, None)).await
}
async fn put_table(State(a): S, Path(n): Path<String>, Json(r): Json<TableRule>) -> Out {
    change(&a, Change::Table(n, Some(r))).await
}
async fn del_table(State(a): S, Path(n): Path<String>) -> Out {
    change(&a, Change::Table(n, None)).await
}
async fn put_query(State(a): S, Path(n): Path<String>, Json(mut r): Json<QueryRule>) -> Out {
    if r.note.is_none() {
        r.note = u64::from_str_radix(&n, 16)
            .ok()
            .and_then(|i| a.reg.digests.get(&i).map(|d| d.text.chars().take(200).collect()));
    }
    change(&a, Change::Query(n, Some(r))).await
}
async fn del_query(State(a): S, Path(n): Path<String>) -> Out {
    change(&a, Change::Query(n, None)).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FlushAsk {
    #[serde(default)]
    all: bool,
    table: Option<String>,
    query: Option<String>,
}
async fn flush(State(a): S, Json(f): Json<FlushAsk>) -> Out {
    let mut c = vec![];
    c.extend(f.all.then_some(Change::FlushAll));
    c.extend(f.table.map(Change::FlushTable));
    c.extend(f.query.map(Change::FlushQuery));
    if c.is_empty() {
        return Err(Fail(StatusCode::BAD_REQUEST, "say what to flush: all, table or query".into()));
    }
    a.change(c).await?;
    Ok(Json(json!({ "ok": true })))
}

/// Prometheus text format.
struct Page {
    out: String,
    /// On every line, for proxies of several database clusters.
    cluster: String,
}
impl Page {
    fn head(&mut self, name: &str, kind: &str, help: &str) {
        self.out += &format!("# HELP funcache_{name} {help}\n# TYPE funcache_{name} {kind}\n");
    }
    fn line(&mut self, name: &str, labels: &[(&str, &str)], v: f64) {
        self.out += "funcache_";
        self.out += name;
        for (i, (k, x)) in [("db_cluster", self.cluster.as_str())].iter().chain(labels).enumerate() {
            let x = x.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', " ");
            self.out += &format!("{}{k}=\"{x}\"", if i == 0 { '{' } else { ',' });
        }
        self.out += "} ";
        self.out += &format!("{v}\n");
    }
    fn one(&mut self, name: &str, kind: &str, help: &str, v: f64) {
        self.head(name, kind, help);
        self.line(name, &[], v);
    }
    fn count(&mut self, name: &str, help: &str, v: u64) {
        self.one(name, "counter", help, v as f64);
    }
    /// One counter with a line for each value of a label.
    fn split(&mut self, name: &str, label: &str, help: &str, v: &[(&str, f64)]) {
        self.head(name, "counter", help);
        v.iter().for_each(|(k, v)| self.line(name, &[(label, k)], *v));
    }
    fn hist(&mut self, name: &str, labels: &[(&str, &str)], h: &HistCounts) {
        let (bucket, mut n) = (format!("{name}_bucket"), 0);
        for (i, c) in h.n.iter().enumerate() {
            n += c;
            let le = BUCKETS_US.get(i).map_or("+Inf".into(), |b| secs(*b).to_string());
            self.line(&bucket, &[labels, &[("le", &le)]].concat(), n as f64);
        }
        self.line(&format!("{name}_sum"), labels, secs(h.us));
        self.line(&format!("{name}_count"), labels, n as f64);
    }
}
fn secs(us: u64) -> f64 {
    us as f64 / 1e6
}

async fn metrics(State(a): S) -> impl IntoResponse {
    let mut p = Page { out: String::new(), cluster: a.cfg.cluster.clone() };
    let t = a.reg.stripes.totals();
    let answers = [t.hit_local, t.hit_shared, t.coalesced, t.miss, t.bypass];
    let by_source = |v: [f64; stats::SOURCES]| -> Vec<(&str, f64)> { SOURCE_NAMES.into_iter().zip(v).collect() };
    p.split(
        "answers_total",
        "source",
        "Queries by where the answer came from: local cache, shared cache, another client's identical query, the database although cacheable, or the database because not cacheable.",
        &by_source(answers.map(|x| x as f64)),
    );
    p.split("answer_bytes_total", "source", "Bytes sent to clients.", &by_source(t.bytes.map(|x| x as f64)));
    if a.cfg.stats.timing {
        let times = a.reg.stripes.times();
        p.head("response_seconds", "histogram", "Time from the arrival of a query to the end of its answer.");
        for (s, h) in SOURCE_NAMES.iter().zip(times.all()) {
            p.hist("response_seconds", &[("source", s)], h);
        }
        if a.shared.is_some() {
            p.head("shared_lookup_seconds", "histogram", "Time of one lookup in the shared cache. If nothing is found, it includes taking the right to run the query.");
            p.hist("shared_lookup_seconds", &[("found", "yes")], &times.found);
            p.hist("shared_lookup_seconds", &[("found", "no")], &times.missing);
        }
    }
    p.split(
        "database_seconds_total",
        "by",
        "Time the database spent on queries of clients and on refreshes.",
        &[("clients", secs(t.backend_us.saturating_sub(t.refresh_us))), ("refreshes", secs(t.refresh_us))],
    );
    p.one(
        "database_saved_seconds_total",
        "counter",
        "Time the database would have spent on the answers that came from the cache.",
        secs(t.saved_us),
    );
    p.count("database_queries_total", "Queries sent to the database, refreshes included.", t.backend_calls);
    p.count("database_errors_total", "Queries that the database answered with an error.", t.backend_errors);
    p.count("database_connects_total", "Connections opened to the database.", a.backend.connects.load(Relaxed));

    let reasons: Vec<(String, usize)> = No::ALL.iter().enumerate().map(|(i, n)| (n.name(), i)).collect();
    let used = |v: [f64; No::COUNT]| -> Vec<(&str, f64)> {
        reasons.iter().filter(|(_, i)| t.not_cached[*i] > 0).map(|(n, i)| (n.as_str(), v[*i])).collect()
    };
    p.split(
        "not_cached_total",
        "reason",
        "Queries that could not use the cache.",
        &used(t.not_cached.map(|x| x as f64)),
    );
    p.split(
        "not_cached_seconds_total",
        "reason",
        "Database time of queries that could not use the cache.",
        &used(t.not_cached_us.map(secs)),
    );
    p.count("too_large_total", "Results larger than cache.max_result.", t.too_large);

    p.one("local_cache_bytes", "gauge", "Memory used by the local cache.", a.local.map.weight() as f64);
    p.one("local_cache_max_bytes", "gauge", "cache.local_size", a.local.map.capacity() as f64);
    p.one("local_cache_entries", "gauge", "Results in the local cache.", a.local.map.len() as f64);
    p.split(
        "local_cache_removed_total",
        "reason",
        "Results that left the local cache: at the end of their TTL, or before it to make room.",
        &[("expired", t.expired as f64), ("evicted", t.evicted as f64)],
    );
    p.split(
        "evicted_too_early_total",
        "found",
        "Queries whose result had been evicted from the local cache although still valid, by where the answer came from instead.",
        &[("shared", t.early_shared as f64), ("database", t.early_miss as f64)],
    );
    if let Some(s) = &a.shared {
        p.one("shared_cache_available", "gauge", "1 if the shared cache answers.", !s.down.load(Relaxed) as u8 as f64);
        p.one("shared_cache_bytes", "gauge", "Size of the shared cache, compressed.", s.bytes.load(Relaxed) as f64);
        p.one("shared_cache_max_bytes", "gauge", "fdb.max_size", a.cfg.fdb.max_size.0 as f64);
        p.split(
            "shared_lookups_total",
            "result",
            "Lookups in the shared cache. busy: another proxy was running the query.",
            &[("found", t.shared_found as f64), ("missing", t.shared_missing as f64), ("busy", t.shared_busy as f64)],
        );
        p.count("shared_errors_total", "Failed operations of the shared cache.", t.shared_errors);
        p.count("shared_stored_total", "Results written to the shared cache.", t.shared_stored);
        p.count(
            "shared_stored_bytes_total",
            "Bytes written to the shared cache, before compression.",
            t.shared_stored_bytes,
        );
        p.split(
            "shared_not_stored_total",
            "reason",
            "Results kept out of the shared cache: it is full, or the TTL is below fdb.min_ttl.",
            &[("full", t.shared_full as f64), ("short_ttl", t.shared_short_ttl as f64)],
        );
    }

    p.split(
        "refreshes_total",
        "result",
        "Refreshes ahead of expiry. shared: another proxy had done it. no_connection: none was free.",
        &[
            ("ok", t.refresh as f64),
            ("shared", t.refresh_shared as f64),
            ("failed", t.refresh_failed as f64),
            ("no_connection", t.refresh_no_connection as f64),
        ],
    );
    let use_ = [("yes", t.refresh_used as f64), ("no", t.refresh_unused as f64)];
    p.split(
        "refreshed_results_total",
        "used",
        "Refreshed results that left the cache, by whether anyone had used them.",
        &use_,
    );
    let time = [("yes", secs(t.refresh_used_us)), ("no", secs(t.refresh_unused_us))];
    p.split(
        "refreshed_results_seconds_total",
        "used",
        "Database time of the refreshes that produced these results.",
        &time,
    );
    p.count("refreshed_results_hits_total", "Answers given from these results.", t.refresh_hits);
    p.count("refreshes_unchanged_total", "Refreshes that returned the same result as before.", t.refresh_same);
    p.count(
        "refresh_missed_total",
        "Popular results that expired without a refresh, so that a client had to wait.",
        t.refresh_missed,
    );

    p.one(
        "refresh_missed_seconds_total",
        "counter",
        "Time these queries take on the database.",
        secs(t.refresh_missed_us),
    );

    p.one("connections_open", "gauge", "Client connections.", a.reg.open.load(Relaxed) as f64);
    p.count("connections_total", "Client connections since the start.", t.connections);
    p.count("login_failures_total", "Refused logins.", t.auth_failed);
    p.one("pool_idle_connections", "gauge", "Database connections waiting in the pool.", a.backend.idle_len() as f64);
    p.count("pool_reused_total", "Logins that used a pooled connection.", t.pool_reused);
    p.one("query_patterns", "gauge", "Query patterns seen.", a.reg.digests.len() as f64);

    let mut rows: Vec<Row> = match a.cfg.stats.metrics_queries {
        0 => vec![],
        _ => a.reg.digests.iter().map(|d| d.row()).collect(),
    };
    rows.sort_by_key(|r| std::cmp::Reverse(r.c.backend_us + r.c.saved_us));
    rows.truncate(a.cfg.stats.metrics_queries);
    if !rows.is_empty() {
        p.head(
            "query_info",
            "gauge",
            "Text of the query patterns with the most database time, with and without the cache.",
        );
        rows.iter().for_each(|r| {
            let text: String = r.text.chars().take(200).collect();
            p.line("query_info", &[("query", &r.id), ("text", &text)], 1.0);
        });
        type Get = fn(&stats::Counts) -> f64;
        let mut each = |name: &str, help: &str, label: &str, get: &[(&str, Get)]| {
            p.head(name, "counter", help);
            for r in &rows {
                for (k, f) in get {
                    let l = [("query", r.id.as_str()), (label, k)];
                    p.line(name, if label.is_empty() { &l[..1] } else { &l }, f(&r.c));
                }
            }
        };
        each(
            "query_answers_total",
            "Calls of the pattern by where the answer came from.",
            "source",
            &[
                ("local", |c| c.hit_local as f64),
                ("shared", |c| c.hit_shared as f64),
                ("waited", |c| c.coalesced as f64),
                ("database", |c| c.calls.saturating_sub(c.hits()) as f64),
            ],
        );
        each(
            "query_database_seconds_total",
            "Database time of the pattern, refreshes included.",
            "",
            &[("", |c| secs(c.backend_us))],
        );
        each("query_saved_seconds_total", "Database time that the cache avoided.", "", &[("", |c| secs(c.saved_us))]);
        each(
            "query_refreshed_results_total",
            "Refreshed results that left the cache, by whether anyone had used them.",
            "used",
            &[("yes", |c| c.refresh_used as f64), ("no", |c| c.refresh_unused as f64)],
        );
    }
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], p.out)
}
