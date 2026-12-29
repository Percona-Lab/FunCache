//! HTTP interface for operators: status, query statistics, rules, flushes, Prometheus metrics.

use crate::app::{App, NodeInfo};
use crate::policy::{Change, QueryRule, TableRule, UserRule};
use crate::stats::{Row, now_ms};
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

fn totals(a: &App) -> Value {
    a.reg.totals.backend_connects.store(a.backend.connects.load(Relaxed), Relaxed);
    serde_json::to_value(&a.reg.totals).unwrap_or_default()
}

#[derive(Deserialize)]
#[serde(default)]
struct Ask {
    /// load (time on the server), calls, repeat, hits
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
    /// Share of calls whose identical statement was seen at most 1s / 10s / 60s / 10min earlier.
    repeat_pct: Option<[f64; 4]>,
    /// How often a repeated statement returned the same result.
    unchanged_pct: Option<f64>,
    /// Server time that a cache could have saved with a 10 s TTL, roughly.
    could_save_ms: f64,
    rule: Option<Value>,
}

fn report(r: Row, a: &App) -> Report {
    let pct = |x: u64, y: u64| if y == 0 { 0.0 } else { (x as f64 * 1000.0 / y as f64).round() / 10.0 };
    let mut rep = r.repeat;
    for i in 1..4 {
        rep[i] += rep[i - 1];
    }
    let repeat_pct = rep.map(|x| pct(x, r.sampled));
    let avg_ms = if r.backend_calls == 0 { 0.0 } else { r.backend_us as f64 / r.backend_calls as f64 / 1000.0 };
    Report {
        hit_pct: pct(r.hit_local + r.hit_shared + r.coalesced, r.calls),
        avg_ms: (avg_ms * 1000.0).round() / 1000.0,
        repeat_pct: (r.sampled > 0).then_some(repeat_pct),
        unchanged_pct: (r.compared > 0).then(|| pct(r.same, r.compared)),
        could_save_ms: (r.backend_us as f64 / 1000.0 * repeat_pct[1] / 100.0).round(),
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
    let mut out: Vec<Report> = rows.into_iter().map(|r| report(r, &a)).collect();
    let by: fn(&Report) -> f64 = match q.sort.as_str() {
        "load" => |r| r.row.backend_us as f64,
        "calls" => |r| r.row.calls as f64,
        "repeat" => |r| r.could_save_ms,
        "hits" => |r| r.hit_pct,
        _ => return Err(Fail(StatusCode::BAD_REQUEST, "sort by load, calls, repeat or hits".into())),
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

async fn metrics(State(a): S) -> String {
    let mut o = String::new();
    let mut put =
        |name: &str, v: f64, kind: &str| o.push_str(&format!("# TYPE funcache_{name} {kind}\nfuncache_{name} {v}\n"));
    if let Value::Object(t) = totals(&a) {
        for (k, v) in t {
            let gauge = k == "connections_open";
            put(
                &if gauge { k } else { format!("{k}_total") },
                v.as_f64().unwrap_or(0.0),
                if gauge { "gauge" } else { "counter" },
            );
        }
    }
    put("local_cache_bytes", a.local.map.weight() as f64, "gauge");
    put("local_cache_entries", a.local.map.len() as f64, "gauge");
    put("pool_idle_connections", a.backend.idle_len() as f64, "gauge");
    put("query_patterns", a.reg.digests.len() as f64, "gauge");
    if let Some(s) = &a.shared {
        put("shared_cache_bytes", s.bytes.load(Relaxed) as f64, "gauge");
        put("shared_cache_available", (!s.down.load(Relaxed)) as u8 as f64, "gauge");
    }
    o
}
