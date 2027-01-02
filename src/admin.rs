//! HTTP interface for operators: status, query statistics, rules, flushes, Prometheus metrics.

use crate::app::{App, Common, NodeInfo};
use crate::config::{Compress, Mcp, Quota, Share};
use crate::dbload::DbLimits;
use crate::limiter::Limiter;
use crate::mcp::{self, Access};
use crate::owned::{self, How, Key, Refused};
use crate::policy::{Change, InTransaction, No, QueryRule, Reads, Rules, Source, TableRule, UserRule};
use crate::report::{self, pct};
use crate::sharing;
use crate::state::Code;
use crate::stats::{self, BUCKETS_US, Digest, HistCounts, Row, SOURCE_NAMES, now_ms};
use crate::tenants::{Tenant, UsageCounts};
use crate::topology::{Server, View};
use crate::transfer;
use crate::usage::{Used, hour, hour_text};
use anyhow::{Context, Result};
use axum::extract::{FromRef, FromRequestParts, Path, Query, Request, State};
use axum::http::request::Parts;
use axum::http::{Method, StatusCode, Uri, header};
use axum::middleware::{Next, from_fn_with_state};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, patch, post, put};
use axum::{Extension, Json, Router};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::collections::{BTreeMap, HashMap};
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
        let status = e.downcast_ref::<Refused>().and_then(|r| StatusCode::from_u16(r.status).ok());
        Fail(status.unwrap_or(StatusCode::BAD_REQUEST), format!("{e:#}"))
    }
}
type Out = Result<Json<Value>, Fail>;
/// All server groups; at least one.
type S = State<Groups>;
#[derive(Clone)]
struct Groups(Arc<Vec<Arc<App>>>);
impl std::ops::Deref for Groups {
    type Target = Vec<Arc<App>>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
/// The groups can come and go.
#[derive(Clone)]
struct Process(Arc<Common>);
impl FromRef<Process> for Groups {
    fn from_ref(p: &Process) -> Self {
        Groups(p.0.groups.load_full())
    }
}

#[derive(Deserialize)]
struct AskGroup {
    server_group: Option<String>,
}
/// The groups the request is about.
fn chosen(all: &[Arc<App>], parts: &Uri) -> Result<Vec<Arc<App>>, Fail> {
    let bad = |e: String| Fail(StatusCode::BAD_REQUEST, e);
    let Query(q) = Query::<AskGroup>::try_from_uri(parts).map_err(|e| Fail(StatusCode::CONFLICT, e.to_string()))?;
    let Some(name) = q.server_group else { return Ok(all.to_vec()) };
    match all.iter().find(|a| a.cfg.cluster == name) {
        Some(a) => Ok(vec![a.clone()]),
        None => Err(bad(format!("no server group {name:?}; there are: {}", names(all)))),
    }
}
fn names(all: &[Arc<App>]) -> String {
    all.iter().map(|a| a.cfg.cluster.as_str()).collect::<Vec<_>>().join(", ")
}

/// For requests about one group.
struct One(Arc<App>);
impl FromRequestParts<Process> for One {
    type Rejection = Fail;
    async fn from_request_parts(p: &mut Parts, all: &Process) -> Result<Self, Fail> {
        let all = &Groups::from_ref(all);
        match &chosen(all, &p.uri)?[..] {
            [a] => Ok(One(a.clone())),
            v => Err(Fail(StatusCode::BAD_REQUEST, format!("say which server group (--server-group): {}", names(v)))),
        }
    }
}

pub fn router(common: &Arc<Common>) -> Router {
    let app = Process(common.clone());
    let api = Router::new()
        .route("/metrics", get(metrics))
        .route("/v1/status", get(status))
        .route("/v1/state", get(show_state))
        .route("/v1/groups", get(groups))
        .route("/v1/users", get(users))
        .route("/v1/usage", get(usage))
        .route("/v1/servers", get(servers))
        .route("/v1/changes", get(changes))
        .route("/v1/queries", get(queries))
        .route("/v1/report", get(show_report))
        .route("/v1/rules", get(rules))
        .route("/v1/rules/users/{name}", put(put_user).patch(patch_user_rule).delete(del_user))
        .route("/v1/rules/tables/{name}", put(put_table).patch(patch_table).delete(del_table))
        .route("/v1/rules/queries/{id}", put(put_query).patch(patch_query).delete(del_query))
        .route("/v1/rules/queries", patch(patch_by_text))
        .route("/v1/rules/owned/{owner}", put(put_owned))
        .route("/v1/export", get(export))
        .route("/v1/import", post(import))
        .route("/v1/purge", post(purge))
        .route("/v1/rules/quota", patch(patch_group).delete(del_group))
        .route("/v1/rules/quota/{user}", patch(patch_user).delete(del_user_quota))
        .route("/v1/explain", post(explain))
        .route("/v1/flush", post(flush))
        .route("/v1/trace", get(trace_status).post(trace_start).delete(trace_stop))
        .route("/v1/trace/data", get(trace_data))
        .route("/v1/reload", post(reload))
        .route("/v1/log", get(log).patch(patch_log))
        .route("/v1/mirror", get(mirror).patch(patch_mirror))
        .with_state(app.clone());
    let mcp = Router::new().route("/mcp", post(mcp::serve)).with_state(mcp::Inside(api.clone()));
    api.merge(mcp).layer(from_fn_with_state(app, auth))
}

/// For programs: see `crate::state`.
async fn show_state(State(p): State<Process>) -> Json<Value> {
    Json(crate::state::show(&p.0, None))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LogChange {
    filter: String,
}
/// What gets into the log.
async fn log() -> Json<Value> {
    Json(json!({ "filter": crate::log::filter() }))
}
async fn patch_log(Json(c): Json<LogChange>) -> Out {
    crate::log::set_filter(&c.filter).map_err(|e| Fail(StatusCode::BAD_REQUEST, format!("{e:#}")))?;
    Ok(log().await)
}

/// Read the configuration file again.
async fn reload(State(p): State<Process>) -> Out {
    let r = p.0.reload.get().ok_or_else(|| Fail(StatusCode::SERVICE_UNAVAILABLE, "not started yet".into()))?;
    r.reload(&p.0).await?;
    Ok(Json(json!(r.status())))
}

async fn auth(State(p): State<Process>, mut req: Request, next: Next) -> Response {
    let cfg = &p.0.cfg.admin;
    if cfg.mcp == Mcp::Off && req.uri().path() == "/mcp" {
        return StatusCode::NOT_FOUND.into_response();
    }
    let mut access = Access::Full;
    if let Some(t) = cfg.token() {
        let given = req
            .headers()
            .get(header::AUTHORIZATION)
            .and_then(|v| v.to_str().ok())
            .and_then(|v| v.strip_prefix("Bearer "));
        let is = |t: crate::secrets::Source| given.is_some_and(|g| t.has_token(g));
        if !is(t) {
            if !cfg.read_token().is_some_and(is) {
                return Fail(StatusCode::UNAUTHORIZED, "missing or wrong token".into()).into_response();
            }
            access = Access::Read;
            if req.method() != Method::GET && !["/mcp", "/v1/explain"].contains(&req.uri().path()) {
                return Fail(StatusCode::FORBIDDEN, "this token does not allow changes".into()).into_response();
            }
        }
    } else if req.headers().contains_key(header::ORIGIN) {
        // Without a token, do not let web pages in a local browser use the interface.
        return Fail(StatusCode::FORBIDDEN, "requests from browsers need a token".into()).into_response();
    }
    if cfg.mcp == Mcp::Read && req.uri().path() == "/mcp" {
        access = Access::Read;
    }
    req.extensions_mut().insert(access);
    next.run(req).await
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AskTrace {
    seconds: u64,
    /// With the texts of queries, without values, and names of tables and users.
    #[serde(default = "yes")]
    names: bool,
}
fn yes() -> bool {
    true
}
/// Record what happens to queries: see `crate::trace`.
async fn trace_start(One(a): One, Json(q): Json<AskTrace>) -> Out {
    crate::trace::Trace::start(&a.reg.stripes, q.seconds, q.names)
        .map_err(|e| Fail(StatusCode::CONFLICT, e.to_string()))?;
    Ok(Json(a.reg.stripes.trace.status()))
}
async fn trace_stop(One(a): One) -> Out {
    a.reg.stripes.trace.stop();
    Ok(Json(a.reg.stripes.trace.status()))
}
async fn trace_data(One(a): One) -> Result<Response, Fail> {
    let d = a.reg.stripes.trace.data().ok_or_else(|| Fail(StatusCode::NOT_FOUND, "no finished recording".into()))?;
    Ok(([(header::CONTENT_TYPE, "application/gzip")], d).into_response())
}
/// Also the settings and the machine, as far as they matter for what the cache does. No accounts or addresses.
async fn trace_status(One(a): One) -> Out {
    let c = &a.cfg;
    let latency = a.shared.as_ref().map(|s| s.cluster.look.get());
    Ok(Json(json!({
        "trace": a.reg.stripes.trace.status(),
        "machine": { "cpus": std::thread::available_parallelism().map_or(0, |n| n.get()), "memory_bytes": crate::limit::machine() },
        "settings": {
            "version": crate::version::VERSION,
            "tree": crate::version::TREE,
            "protocol": format!("{:?}", c.protocol),
            "threads": c.threads,
            "local_bytes": a.local().capacity(),
            "max_result": c.cache.max_result.0,
            "compress": format!("{:?}", c.cache.compress),
            "in_transaction": format!("{:?}", c.cache.in_transaction),
            "read_your_writes": c.cache.read_your_writes,
            "prefetch": { "enabled": c.prefetch.enabled, "min_hits": c.prefetch.min_hits, "max_age_ms": c.prefetch.max_age.0,
                "concurrency": c.prefetch.concurrency, "max_slowdown": c.prefetch.max_slowdown, "max_saturation": c.prefetch.max_saturation, "borrow_max_ms": c.prefetch.borrow_max.0, "account": c.prefetch.login().is_some() },
            "invalidation": { "enabled": a.changes.on(), "by": a.changes.by(), "min_ttl_ms": c.invalidation.min_ttl.0, "fallback_ttl_ms": c.invalidation.fallback_ttl.0 },
            "shared": a.shared.is_some().then(|| json!({ "share": format!("{:?}", c.shared.share), "min_ttl_ms": c.shared.min_ttl.0, "lookup_us": latency })),
            "pool": c.pool.enabled,
        },
    })))
}

/// Examples have values from queries: not for those who may only read.
async fn mirror(One(a): One, Extension(access): Extension<Access>) -> Out {
    Ok(Json(match &*a.mirror.load() {
        Some(m) => m.status(access == Access::Full),
        None => json!({ "configured": false, "server_group": a.cfg.cluster, "on": false }),
    }))
}
/// Of this proxy, until it is started again.
async fn patch_mirror(One(a): One, Json(c): Json<crate::mirror::Change>) -> Out {
    let m = a
        .mirror
        .load_full()
        .ok_or_else(|| anyhow::anyhow!("set [mirror] address and user in the configuration first"))?;
    m.change(&c)?;
    Ok(Json(m.status(true)))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AskExplain {
    sql: String,
    #[serde(default)]
    user: String,
    #[serde(default)]
    database: String,
    /// What the connection has set with @sqlcache, or sqlcache.hint.
    #[serde(default)]
    session: String,
}
/// Would the statement be cached? It is not run, and leaves no traces in the statistics.
/// Does this pattern use the shared cache at the moment, and why?
fn shared_cache(a: &App, d: &Digest, ttl_ms: u64) -> Value {
    let Some(s) = &a.shared else { return json!("none is configured") };
    if s.cluster.all().is_empty() {
        return json!({ "used": false, "why": "there are no cache nodes" });
    }
    let f = &a.cfg.shared;
    if ttl_ms < f.min_ttl.0 {
        return json!({ "used": false, "why": "the TTL is below shared.min_ttl" });
    }
    // A key outside of the sample.
    let look = s.cluster.look.get();
    let used = sharing::worth(f, look, d, 1);
    let ms = |x: Option<f64>| x.map(|us| (us / 10.0).round() / 100.0);
    json!({
        "used": used,
        "why": match (f.share, d.run_us.get(), used) {
            (Share::Always, ..) => "shared.share = \"always\"",
            (_, None, _) => "it has not run yet, so nothing is known about its speed",
            (.., true) => "it saves time",
            (.., false) if f.share_sample > 0 => "asking would take longer than it saves; only a sample does",
            (.., false) => "asking would take longer than it saves",
        },
        "query_ms": ms(d.run_us.get()),
        "lookup_ms": ms(look),
        "found_pct": d.found.get().map(|x| (x * 100.0).round()),
    })
}

fn digest(a: &App, sql: &str, user: &str, database: &str) -> (crate::sql::Scan, Digest, Reads) {
    if a.postgresql() {
        return crate::pgsql::names::understand(a, sql.as_bytes(), user, database);
    }
    let sc = crate::sql::scan(sql.as_bytes(), false);
    let d = Digest::new(sql.as_bytes(), &sc);
    let reads = Reads::new(&d, database);
    (sc, d, reads)
}

async fn explain(One(a): One, Json(q): Json<AskExplain>) -> Out {
    let (sc, d, reads) = digest(&a, &q.sql, &q.user, &q.database);
    let policy = a.policy.load();
    let hints = crate::sql::Hints { comment: sc.directive, session: crate::sql::session_directive(&q.session) };
    let r = policy.decide(&q.user, &reads, &d, hints);
    let known = a.reg.digests.get(&d.id).map(|k| k.clone());
    let mut v = json!({
        "id": d.id_text,
        "pattern": d.text,
        "cached": r.is_ok(),
        "tables": reads.tables[..],
    });
    match r {
        Ok(g) => {
            v["ttl_ms"] = json!(g.ttl_ms);
            v["because_of"] = json!(match g.source {
                Source::Comment => "the comment in the query",
                Source::Query => "the rule for this pattern",
                Source::Session => "what the session has set",
                Source::User => "the rule for the user",
                Source::Table => "the rules for its tables",
            });
            if a.changes.on() {
                let m = policy.mins(&q.user, &d, &reads, hints, a.changes.min_ttl());
                v["min_ttl_ms"] = json!(m.least.min(g.ttl_ms));
                v["ends_early"] = json!(match m.unknown {
                    true => "when any table changes, because it is not known which ones it reads",
                    false if a.changes.writes() => "when a write to one of its tables passes through FunCache",
                    false => "when one of its tables changes",
                });
            }
            v["refreshed_before_expiry"] = json!(g.prefetch.unwrap_or(a.cfg.prefetch.enabled));
            v["shared_cache"] = shared_cache(&a, known.as_deref().unwrap_or(&d), g.ttl_ms);
            let u = policy.rules.users.get(&q.user);
            let shared = u.and_then(|u| u.group.as_ref());
            v["results_shared_with"] = json!(
                shared.map_or("nobody: every user has private results".into(), |g| format!("users of the group {g}"))
            );
            let t = u.and_then(|u| u.in_transaction).unwrap_or(a.cfg.cache.in_transaction);
            v["in_a_transaction"] = json!(match t {
                InTransaction::Never => "always asks the database, also with autocommit=0",
                InTransaction::UntilWrite => "cached until the transaction writes",
            });
        }
        Err(no) => {
            v["reason"] = json!(no.name());
            v["meaning"] = json!(report::why(&no.name()));
            v["what_to_do"] = json!(report::remedy(&no.name()));
        }
    }
    let mut notes = vec![];
    if sc.directive.is_some_and(|d| d.ttl_ms.is_none() && d.min_ttl_ms.is_none() && !d.refresh && d.prefetch.is_none())
    {
        notes.push("The sqlcache comment has no time that can be understood. Example: /* sqlcache: ttl=30s */");
    }
    if !q.session.trim().is_empty() && hints.session.is_none() {
        notes.push("What the session has set has nothing that can be understood. Example: ttl=30s");
    }
    let min = |t: Option<u64>| t.is_some_and(|t| t > 0);
    let rule = policy.query(&d);
    if let Some(r) = rule {
        v["rule"] = json!(r);
    }
    let tables = reads.tables.iter().filter_map(|t| policy.table_key(t)).map(Key::Table);
    let keys = [Key::Query(d.id_text.clone()), Key::User(q.user.clone())].into_iter().chain(tables);
    let owner = |k: Key| Some((k.path(), policy.rules.owners.get(&k.path())?.clone()));
    let owners: BTreeMap<_, _> = keys.filter_map(owner).collect();
    if !owners.is_empty() {
        // The rules that matter here, and who manages them.
        v["owners"] = json!(owners);
    }
    let q_min = rule.and_then(|q| q.min_ttl);
    if !a.changes.on() && (min(sc.directive.or(hints.session).and_then(|d| d.min_ttl_ms)) || min(q_min)) {
        notes
            .push("min_ttl has no effect: this server group does not follow changes in the database ([invalidation]).");
    }
    if reads.nondeterministic {
        notes.push(
            "It uses NOW(), RAND() or similar. Rules for tables or users do not cache it; a comment or a rule for the \
             pattern does, and then the answer has the value from when it was stored.",
        );
    }
    if q.user.is_empty() && policy.rules.users.values().any(|u| u.ttl.is_some()) {
        notes.push("There are rules for users: say which user, the answer may differ.");
    }
    if q.database.is_empty() && d.shape.tables.iter().any(|t| !t.contains('.')) {
        notes.push("Say which database: rules for tables need it.");
    }
    if !notes.is_empty() {
        v["notes"] = json!(notes);
    }
    v["seen"] = known.map_or(Value::Null, |k| serde_json::to_value(row_report(k.row(), &a)).unwrap_or_default());
    if let Some(s) = v["seen"].as_object_mut() {
        s.retain(|k, _| {
            ["calls", "hit_pct", "avg_ms", "saved_ms", "would_hit_pct", "outdated_pct", "could_save_ms", "not_cached"]
                .contains(&k.as_str())
        });
    }
    Ok(Json(v))
}

/// Of one group; with several, a list.
async fn status(State(all): S, uri: Uri) -> Out {
    let mut v = vec![];
    for a in &chosen(&all, &uri)? {
        v.push(status_of(a).await);
    }
    Ok(Json(if v.len() == 1 { v.remove(0) } else { json!({ "server_groups": v }) }))
}

/// What the groups use, side by side.
async fn groups(State(all): S, uri: Uri) -> Out {
    let one = |a: &Arc<App>| {
        let (t, quota) = (a.reg.stripes.totals(), a.quota.load());
        json!({
            "server_group": a.cfg.cluster,
            "suspended": quota.suspended == Some(true),
            "limit": limit_of(&a.limit),
            "database": database_of(&a.db, [t.db_waited, t.db_waited_us, t.db_refused, t.db_timed_out, t.db_would_wait, t.db_overran]),
            "waited": t.waited,
            "waited_ms": t.waited_us / 1000,
            "request_units": t.units / 1000,
            "queries": t.queries,
            "from_cache": t.hit_local + t.hit_shared + t.coalesced,
            "database_ms": t.backend_us / 1000,
            "saved_ms": t.saved_us / 1000,
            "refresh_ms": t.refresh_us / 1000,
            "sent_bytes": t.bytes.iter().sum::<u64>(),
            "local_bytes": t.local_bytes,
            "local_entries": t.local_entries,
            "local_quota_bytes": quota.local_size.map(|s| s.0),
            "local_max_bytes": a.local().capacity(),
            "evicted": t.evicted,
            "shared_bytes": a.shared.as_ref().map(|s| s.bytes.load(Relaxed)),
            "shared_quota_bytes": quota.shared_size.map(|s| s.0),
            "shared_max_bytes": a.shared.as_ref().map(|s| s.cluster.size()),
            "connections": a.reg.open.load(Relaxed),
            "connections_active": a.reg.stripes.doing()[0],
            "connections_elsewhere": a.elsewhere.load(Relaxed),
            "connections_quota": quota.max_connections,
            "connections_max": a.cfg.max_connections,
            "connections_refused": t.too_many_connections,
        })
    };
    Ok(Json(chosen(&all, &uri)?.iter().map(one).collect()))
}

/// Limits of the database, and what they did. The limits are null if there are none.
fn database_of(l: &DbLimits, waited: [u64; 6]) -> Value {
    let q = l.quota.load();
    let [waits, us, refused, timed_out, would_wait, overran] = waited;
    let timeout = q.database_timeout.map(|t| t.0);
    let limits = l.on() || timeout.is_some();
    let (running, waiting) = l.slots.now();
    json!({
        "limits": limits.then(|| json!({
            "running": q.database_running,
            "queries_per_second": q.database_queries,
            "seconds_per_second": q.database_time,
            "timeout_ms": timeout,
            "wait_ms": l.wait_ms(),
            "trial": q.database_trial == Some(true),
        })),
        "running": l.slots.on().then_some(running),
        "waiting": l.slots.on().then_some(waiting),
        "waited": waits,
        "waited_ms": us / 1000,
        "refused": refused,
        "timed_out": timed_out,
        "would_wait": would_wait,
        "overran": overran,
    })
}

/// The limit of request units. null = none.
fn limit_of(l: &Limiter) -> Value {
    let Some(r) = l.rate() else { return Value::Null };
    json!({
        "units_per_second": r.earn / 1000,
        "burst_units_per_second": r.burst / 1000,
        "saved_up_units": l.saved_up().unwrap_or(0) / 1000,
        "can_save_units": r.save / 1000,
    })
}

#[derive(Deserialize)]
struct AskUsage {
    since: String,
    #[serde(default)]
    hours: bool,
    #[serde(default)]
    users: bool,
    user: Option<String>,
}
/// By server group or by user; in total or by hour.
async fn usage(State(all): S, uri: Uri, Query(q): Query<AskUsage>) -> Out {
    let bad = |m: &str| Fail(StatusCode::BAD_REQUEST, m.into());
    let ms = crate::sql::parse_duration_ms(&q.since).filter(|m| *m > 0).ok_or(bad("since: for example 6h or 7d"))?;
    let by_user = q.users || q.user.is_some();
    let from = hour(now_ms().saturating_sub(ms));
    let mut out = vec![];
    for a in &chosen(&all, &uri)? {
        a.account().await;
        let mut sum: BTreeMap<(u32, String), Used> = BTreeMap::new();
        for ((h, user), u) in a.ledger.read(a.state.as_ref(), from).await? {
            if user.is_empty() == by_user || q.user.as_ref().is_some_and(|x| *x != user) {
                continue;
            }
            sum.entry((if q.hours { h } else { 0 }, user)).or_default().add(&u);
        }
        let mut rows: Vec<_> = sum.into_iter().collect();
        rows.sort_by_key(|((h, _), u)| (*h, std::cmp::Reverse(u.sums[8])));
        for ((h, user), u) in rows {
            let [queries, from_cache, database_us, refresh_us, saved_us, sent_bytes, waited_us, refused, units] =
                u.sums;
            out.push(json!({
                "server_group": a.cfg.cluster,
                "user": by_user.then_some(user),
                "hour": q.hours.then(|| hour_text(h)),
                "request_units": units / 1000,
                "queries": queries,
                "from_cache": from_cache,
                "database_ms": database_us / 1000,
                "refresh_ms": refresh_us / 1000,
                "saved_ms": saved_us / 1000,
                "sent_bytes": sent_bytes,
                "waited_ms": waited_us / 1000,
                "connections_refused": refused,
                "max_shared_bytes": u.shared_bytes,
                "max_connections": u.connections,
            }));
        }
    }
    Ok(Json(Value::Array(out)))
}

/// What each user uses.
async fn users(State(all): S, uri: Uri) -> Out {
    let groups = chosen(&all, &uri)?;
    let mut out: Vec<(u64, Value)> = vec![];
    for a in &groups {
        for t in &a.tenants.all {
            let (u, quota) = (t.usage(), t.quota.load());
            let v = json!({
                "server_group": a.cfg.cluster,
                "limit": limit_of(&t.limit),
                "database": database_of(&t.db, [u.db_waited, u.db_waited_us, u.db_refused, u.db_timed_out, u.db_would_wait, u.db_overran]),
                "waited": u.waited,
                "waited_ms": u.waited_us / 1000,
                "suspended": t.suspended(),
                "user": t.name,
                "request_units": u.units / 1000,
                "queries": u.queries,
                "from_cache": u.from_cache,
                "database_ms": u.backend_us / 1000,
                "saved_ms": u.saved_us / 1000,
                "refresh_ms": u.refresh_us / 1000,
                "sent_bytes": u.sent_bytes,
                "local_bytes": u.local_bytes,
                "local_entries": u.local_entries,
                "local_quota_bytes": quota.local_size.map(|s| s.0),
                "evicted": u.evicted,
                "shared_bytes": a.shared.as_ref().map(|_| t.shared_bytes.load(Relaxed)),
                "shared_quota_bytes": quota.shared_size.map(|s| s.0),
                "shared_not_stored": u.not_stored,
                "connections": t.open.load(Relaxed),
                "connections_elsewhere": t.elsewhere.load(Relaxed),
                "connections_quota": quota.max_connections,
                "connections_refused": u.refused,
            });
            out.push((u.units, v));
        }
    }
    out.sort_by_key(|x| std::cmp::Reverse(x.0));
    Ok(Json(out.into_iter().map(|x| x.1).collect()))
}

/// Changes in the database, as far as they are followed. By group.
async fn changes(State(all): S, uri: Uri) -> Out {
    let one = |a: &Arc<App>| {
        let mut v = changes_of(a);
        v["tables"] = serde_json::to_value(a.changes.list(100)).unwrap_or_default();
        v
    };
    Ok(Json(chosen(&all, &uri)?.iter().map(one).collect()))
}
fn changes_of(a: &App) -> Value {
    let (c, t) = (&a.changes, a.reg.stripes.totals());
    if !c.on() {
        return json!({ "server_group": a.cfg.cluster, "enabled": false });
    }
    let b = c.beat();
    let by_age: serde_json::Map<_, _> =
        ["1s", "10s", "1m", "10m"].iter().zip(t.changed_age).map(|(k, n)| (k.to_string(), json!(n))).collect();
    json!({
        "server_group": a.cfg.cluster,
        "enabled": true,
        "by": c.by(),
        "working": c.working(),
        "problem": b.problem,
        "up_to_date_ms_ago": c.delay_ms(),
        "read_by_proxy": b.node,
        "read_from": b.server,
        "position": b.position,
        "number": c.seq(),
        "transactions": b.transactions,
        "bytes": b.bytes,
        "views_of_unknown_content": b.unknown_views,
        "databases_followed": b.databases,
        "databases_not_followed": b.missing,
        "min_ttl_ms": c.min_ttl(),
        // Queries that went to the database because of changes, and how many of the results were younger than this.
        "asked_again": t.changed,
        "asked_again_younger_than": by_age,
        "asked_again_unconfirmed": t.unconfirmed,
    })
}

async fn servers(State(all): S, uri: Uri) -> Out {
    Ok(Json(chosen(&all, &uri)?.iter().flat_map(|a| servers_of(a)).collect()))
}

/// What a server is for the proxy.
pub fn role_of(v: &View, s: &Arc<Server>) -> &'static str {
    match () {
        _ if v.primary.as_ref().is_some_and(|p| Arc::ptr_eq(p, s)) => "primary",
        _ if v.reads.iter().any(|r| Arc::ptr_eq(r, s)) => "replica",
        _ => "not used",
    }
}
fn servers_of(a: &App) -> Vec<Value> {
    let v = a.backend.servers.now();
    let one = |s: &Arc<Server>| {
        let seen = s.seen.load();
        json!({
            "server_group": a.cfg.cluster,
            "address": s.address,
            // The address in the configuration, if its name leads to several servers.
            "configured_as": s.origin.as_ref().or(s.configured().then_some(&s.address)),
            "found": !s.configured() && s.origin.is_none(),
            "role": role_of(&v, s),
            // Of the primary: who has chosen it.
            "chosen_by": (role_of(&v, s) == "primary" && a.backend.servers.monitored()).then_some(v.by),
            "version": s.info.load().as_ref().map(|i| i.version.clone()),
            "sessions": s.sessions.load(Relaxed),
            "connects": s.connects.load(Relaxed),
            "monitored": a.backend.servers.monitored(),
            "seen_ms_ago": (seen.at > 0).then(|| now_ms().saturating_sub(seen.at)),
            "error": seen.error,
            "state": seen.facts,
        })
    };
    a.backend.servers.servers.load().iter().map(one).collect()
}

async fn status_of(a: &App) -> Value {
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
    let view = a.backend.servers.now();
    let p = view.primary.as_ref();
    let t = a.reg.stripes.totals();
    let mut v = json!({
        "node": a.node,
        "name": a.common.name,
        "server_group": a.cfg.cluster,
        "version": crate::version::VERSION,
        "tree": crate::version::TREE,
        "uptime_s": (now_ms() - a.started) / 1000,
        "config": a.common.reload.get().map(|r| r.status()),
        "backend": {
            "address": p.map(|p| p.address.clone()),
            "version": p.and_then(|p| Some(p.info.load().as_ref()?.version.clone())),
            "idle_pooled": a.backend.idle_len(),
            "kind": view.kind,
            "problem": view.problem,
        },
        "servers": servers_of(a),
        // The bytes and entries of this group; the space may be shared with others.
        "local_cache": { "entries": t.local_entries, "bytes": t.local_bytes, "max_bytes": a.local().capacity(),
            "compressed_entries": t.local_packed, "saved_bytes": t.local_saved,
            "own": a.own_local() },
        "shared_cache": a.shared.as_ref().map(|s| json!({
            "available": s.cluster.any_up(), "bytes": s.bytes.load(Relaxed),
            "max_bytes": s.cluster.size(), "quota_bytes": a.quota.load().shared_size.map(|q| q.0),
            "quota_used_up": s.full.load(Relaxed),
            "lookup_ms": s.cluster.look.get().map(|us| us / 1000.0),
            "found_at_previous_node": s.cluster.moved_results.load(Relaxed),
            "nodes": s.cluster.all().iter().map(|n| {
                let x = n.stats.load();
                json!({ "name": n.record.name(), "address": n.record.address, "available": n.up(), "leaving": n.leaving.load(Relaxed), "since": n.since(),
                    "bytes": x.bytes, "max_bytes": n.record.size, "entries": x.entries, "evicted": x.evicted })
            }).collect::<Vec<_>>() })),
        "memory": { "process": crate::memory::process(), "in_use": crate::memory::allocated(),
            "overhead": crate::memory::overhead(),
            "limit": crate::limit::now().map(|l| l.0), "counted": crate::limit::now().map(|l| l.1) },
        "shared_state": state,
        "foundationdb": a.state.as_ref().map(|_| a.common.about.foundationdb(&a.common, state == "ok")),
        "invalidation": changes_of(a),
        "running_queries_shared_by_clients": a.local().flights.len(),
        "totals": totals(a),
        "nodes": nodes,
    });
    if let Some(m) = &*a.mirror.load() {
        let f = m.figures();
        let servers = f
            .servers
            .iter()
            .map(|s| json!({ "address": s.address, "available": s.available, "connections": s.connections }));
        v["mirror"] = json!({ "on": f.on, "servers": servers.collect::<Vec<_>>(), "finished": f.finished, "failed": f.failed,
            "dropped": f.dropped.iter().map(|d| d.1).sum::<f64>() as u64 });
    }
    v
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
    let c = connections(a);
    v["connections_active"] = json!(c.active);
    v["connections_in_transaction"] = json!(c.in_transaction);
    v["backend_connections"] = json!({ "open": c.back, "active": c.back_active, "pool": c.pool });
    v["backend_connects"] = json!(a.backend.connects.load(Relaxed));
    v
}

/// The last day if not said otherwise, so that a new problem is not hidden by the months before. None: since the start.
fn period(a: &App, since: Option<&str>) -> Result<Option<u64>, Fail> {
    match since {
        None => Ok(a.history.load().as_ref().map(|_| report::DAY_MS)),
        Some("start") => Ok(None),
        Some(s) => match crate::sql::parse_duration_ms(s).filter(|m| *m > 0) {
            None => {
                Err(Fail(StatusCode::BAD_REQUEST, format!("bad duration {s:?}: for example 10m, 1h, 1d, or start")))
            }
            ms => Ok(ms),
        },
    }
}

/// What the connections do now.
pub struct Connections {
    clients: u64,
    pub active: u64,
    pub in_transaction: u64,
    back: u64,
    back_active: u64,
    pool: u64,
}
pub fn connections(a: &App) -> Connections {
    let [active, in_transaction] = a.reg.stripes.doing();
    let servers = a.backend.servers.servers.load();
    let sum = |f: fn(&Server) -> u64| servers.iter().map(|s| f(s)).sum();
    Connections {
        clients: a.reg.open.load(Relaxed),
        active,
        in_transaction,
        back: sum(|s| s.open.load(Relaxed)),
        back_active: sum(|s| s.active.load(Relaxed)),
        pool: a.backend.idle_len() as u64,
    }
}
impl Connections {
    fn idle(&self) -> u64 {
        self.clients.saturating_sub(self.active + self.in_transaction)
    }
    fn back_idle(&self) -> u64 {
        self.back.saturating_sub(self.back_active + self.in_transaction + self.pool)
    }
}

#[derive(Deserialize)]
struct AskReport {
    since: Option<String>,
    #[serde(default)]
    format: String,
}
async fn show_report(One(a): One, Query(q): Query<AskReport>) -> Result<Response, Fail> {
    let r = report::build(&a, period(&a, q.since.as_deref())?)?;
    Ok(if q.format == "text" { r.text().into_response() } else { Json(r).into_response() })
}

#[derive(Deserialize)]
#[serde(default)]
struct Ask {
    /// load (time on the server), calls, repeat, hits, saved, refresh
    sort: String,
    limit: usize,
    /// Add up all proxies, since their start.
    all_nodes: bool,
    since: Option<String>,
    /// In the text or the id.
    search: String,
}
impl Default for Ask {
    fn default() -> Self {
        Ask { sort: "load".into(), limit: 50, all_nodes: false, since: None, search: String::new() }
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
    /// On the database now, with this proxy, if the rule limits it.
    #[serde(skip_serializing_if = "Option::is_none")]
    running: Option<u64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    waiting: Option<u64>,
}

fn row_report(r: Row, a: &App) -> Report {
    let c = &r.c;
    let now = u64::from_str_radix(&r.id, 16).ok().and_then(|id| a.patterns.get(&id).map(|s| s.now()));
    let avg_ms = if c.backend_calls == 0 { 0.0 } else { c.backend_us as f64 / c.backend_calls as f64 / 1000.0 };
    Report {
        hit_pct: pct(c.hits(), c.calls),
        avg_ms: (avg_ms * 1000.0).round() / 1000.0,
        saved_ms: c.net_us() as f64 / 1000.0,
        would_hit_pct: (c.sampled > 0).then(|| c.would_hit.map(|x| pct(x, c.sampled))),
        outdated_pct: std::array::from_fn(|i| (c.checked[i] > 0).then(|| pct(c.outdated[i], c.checked[i]))),
        could_save_ms: (c.backend_us as f64 / 1000.0 * pct(c.would_hit[1], c.sampled) / 100.0).round(),
        rule: a.policy.load().rules.queries.get(&r.id).and_then(|q| serde_json::to_value(q).ok()),
        running: now.map(|n| n.0),
        waiting: now.map(|n| n.1),
        row: r,
    }
}

async fn queries(One(a): One, Query(q): Query<Ask>) -> Out {
    let shared = a.state.as_ref().filter(|_| q.all_nodes);
    if shared.is_some() && q.since.as_ref().is_some_and(|s| s != "start") {
        return Err(Fail(StatusCode::BAD_REQUEST, "with all proxies only since=start: they share their totals".into()));
    }
    let mut rows = match shared {
        Some(_) => vec![],
        None => report::rows(&a, period(&a, q.since.as_deref())?)?.1,
    };
    if let Some(s) = shared {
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
    let search = q.search.to_lowercase();
    rows.retain(|r| r.id == search || r.text.to_lowercase().contains(&search));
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

/// With the version of the rules, also as an ETag for If-Match.
async fn rules(One(a): One) -> Result<Response, Fail> {
    let version = a.rules_version.load(Relaxed);
    let p = a.policy.load();
    let v = json!({ "version": version, "rules": p.rules, "flushes": p.flushes });
    Ok(([(header::ETAG, format!("\"{version}\""))], Json(v)).into_response())
}

/// How the caller wants rules to be changed: ?force=true, and the version in If-Match.
impl FromRequestParts<Process> for How {
    type Rejection = Fail;
    async fn from_request_parts(p: &mut Parts, all: &Process) -> Result<Self, Fail> {
        #[derive(Deserialize)]
        struct Ask {
            #[serde(default)]
            force: bool,
        }
        let bad = |e: String| Fail(StatusCode::BAD_REQUEST, e);
        let Query(q) = Query::<Ask>::try_from_uri(&p.uri).map_err(|e| bad(e.to_string()))?;
        let version = match p.headers.get(header::IF_MATCH).map(|v| v.to_str().unwrap_or("").trim()) {
            None | Some("*") => None,
            Some(v) => {
                let v = v.trim_start_matches("W/").trim_matches('"').parse();
                Some(v.map_err(|_| bad("If-Match: expected the version of the rules".into()))?)
            }
        };
        let One(a) = One::from_request_parts(p, all).await?;
        Ok(How { force: q.force, version, deny: !a.live_rules() })
    }
}

/// Change a rule as `f` says, and tell what it was.
async fn edit(a: &App, f: impl Fn(&Rules, u64) -> Result<owned::Edit> + Send + Sync) -> Out {
    let said = Mutex::new((Value::Null, Value::Null));
    let decide = |r: &Rules, version| {
        let (c, was, now) = f(r, version)?;
        *said.lock() = (was, now);
        Ok(c)
    };
    let version = a.edit(&decide).await?;
    let (was, now) = said.into_inner();
    Ok(Json(json!({ "ok": true, "version": version, "was": was, "now": now })))
}
type Fields = Json<serde_json::Map<String, Value>>;
async fn patched(a: &App, how: How, key: Key, new: serde_json::Map<String, Value>, note: Option<String>) -> Out {
    // So that it is found under the same name as later.
    let key = named(a, key)?;
    edit(a, |r, v| owned::patch(r, v, how, &key, &new, &note)).await
}
async fn set<T: Serialize>(a: &App, how: How, key: Key, rule: Option<T>) -> Out {
    let (key, rule) = (named(a, key)?, rule.map(|r| serde_json::to_value(r)).transpose().map_err(anyhow::Error::from)?);
    edit(a, |r, v| owned::put(r, v, how, &key, rule.clone())).await
}
const GONE: Option<()> = None;
/// With the name as it is stored.
fn named(a: &App, key: Key) -> Result<Key> {
    let c = match key {
        Key::User(n) => Change::User(n, None),
        Key::Table(n) => Change::Table(n, None),
        Key::Query(n) => Change::Query(n, None),
        Key::Quota(n) => Change::Quota(n, None),
    };
    Ok(Key::of(&c.check(a.postgresql())?).expect("a rule stays a rule"))
}

async fn put_user(One(a): One, how: How, Path(n): Path<String>, Json(r): Json<UserRule>) -> Out {
    set(&a, how, Key::User(n), Some(r)).await
}
async fn del_user(One(a): One, how: How, Path(n): Path<String>) -> Out {
    set(&a, how, Key::User(n), GONE).await
}
async fn patch_user_rule(One(a): One, how: How, Path(n): Path<String>, Json(new): Fields) -> Out {
    patched(&a, how, Key::User(n), new, None).await
}
async fn put_table(One(a): One, how: How, Path(n): Path<String>, Json(r): Json<TableRule>) -> Out {
    set(&a, how, Key::Table(n), Some(r)).await
}
async fn del_table(One(a): One, how: How, Path(n): Path<String>) -> Out {
    set(&a, how, Key::Table(n), GONE).await
}
async fn patch_table(One(a): One, how: How, Path(n): Path<String>, Json(new): Fields) -> Out {
    patched(&a, how, Key::Table(n), new, None).await
}
async fn put_query(One(a): One, how: How, Path(n): Path<String>, Json(mut r): Json<QueryRule>) -> Out {
    r.note = r.note.or_else(|| note_for(&a, &n));
    may_block(&r.note, r.blocked)?;
    set(&a, how, Key::Query(n), Some(r)).await
}
async fn del_query(One(a): One, how: How, Path(n): Path<String>) -> Out {
    set(&a, how, Key::Query(n), GONE).await
}
async fn patch_query(One(a): One, how: How, Path(n): Path<String>, Json(new): Fields) -> Out {
    let note = note_for(&a, &n);
    may_block(&note, new.get("blocked") == Some(&Value::Bool(true)))?;
    patched(&a, how, Key::Query(n), new, note).await
}
async fn patch_user(One(a): One, how: How, Path(u): Path<String>, Json(new): Fields) -> Out {
    patched(&a, how, Key::Quota(Some(u)), new, None).await
}
async fn patch_group(One(a): One, how: How, Json(new): Fields) -> Out {
    patched(&a, how, Key::Quota(None), new, None).await
}
async fn del_user_quota(One(a): One, how: How, Path(u): Path<String>) -> Out {
    set(&a, how, Key::Quota(Some(u)), GONE).await
}
async fn del_group(One(a): One, how: How) -> Out {
    set(&a, how, Key::Quota(None), GONE).await
}

/// The id of a query pattern, from the text of a query. `database`: as in `explain`.
fn id_of(a: &App, sql: &str, database: &str) -> Result<String> {
    anyhow::ensure!(!a.mongodb(), "sql: not for MongoDB; use the id");
    let d = digest(a, sql, "", database).1;
    Ok(d.id_text.clone())
}
/// Take `sql` and `database` out of a rule, and say which query it is.
fn by_text(a: &App, rule: &mut serde_json::Map<String, Value>) -> Result<Option<(String, String)>> {
    let mut text = |k: &str| match rule.remove(k) {
        None => Ok(None),
        Some(Value::String(s)) => Ok(Some(s)),
        Some(_) => anyhow::bail!("{k}: expected a text"),
    };
    let (sql, database) = (text("sql")?, text("database")?);
    let Some(sql) = sql.filter(|s| !s.trim().is_empty()) else { return Ok(None) };
    Ok(Some((id_of(a, &sql, &database.unwrap_or_default())?, sql)))
}
/// A rule for a query by its text instead of its id.
async fn patch_by_text(One(a): One, how: How, Json(mut new): Fields) -> Out {
    let (id, sql) = by_text(&a, &mut new)?.context("say which query: sql, and its database")?;
    may_block(&Some(sql.clone()), new.get("blocked") == Some(&Value::Bool(true)))?;
    let note = note_for(&a, &id).or(Some(sql.chars().take(200).collect()));
    let Json(mut v) = patched(&a, how, Key::Query(id.clone()), new, note).await?;
    v["id"] = json!(id);
    Ok(Json(v))
}

/// All rules of an owner, in the form of `Rules`. Queries can also be a list, each with its `id` or its `sql`.
#[derive(Deserialize)]
#[serde(default, deny_unknown_fields)]
#[derive(Default)]
struct Wanted {
    users: BTreeMap<String, UserRule>,
    tables: BTreeMap<String, TableRule>,
    queries: Queries,
    quota: Option<Quota>,
    user_quotas: BTreeMap<String, Quota>,
}
#[derive(Deserialize)]
#[serde(untagged)]
enum Queries {
    ById(BTreeMap<String, Value>),
    List(Vec<serde_json::Map<String, Value>>),
}
impl Default for Queries {
    fn default() -> Self {
        Queries::List(vec![])
    }
}
#[derive(Deserialize)]
struct AskOwned {
    #[serde(default)]
    take_over: bool,
}
async fn put_owned(
    One(a): One,
    how: How,
    Path(owner): Path<String>,
    Query(q): Query<AskOwned>,
    Json(w): Json<Wanted>,
) -> Result<Response, Fail> {
    owned::check_owner(&owner)?;
    let mut rules =
        Rules { users: w.users, tables: w.tables, quota: w.quota, user_quotas: w.user_quotas, ..Default::default() };
    // In the order of the request.
    let mut ids = vec![];
    let all: Vec<(Option<String>, Value)> = match w.queries {
        Queries::ById(m) => m.into_iter().map(|(id, r)| (Some(id), r)).collect(),
        Queries::List(l) => l.into_iter().map(|r| (None, r.into())).collect(),
    };
    for (i, (id, rule)) in all.into_iter().enumerate() {
        let at = || format!("queries: number {}", i + 1);
        let Value::Object(mut rule) = rule else { return Err(anyhow::anyhow!("{}: expected an object", at()).into()) };
        let named = by_text(&a, &mut rule).with_context(at)?;
        let id = match (id, rule.remove("id"), &named) {
            (Some(id), None, None) => id,
            (None, Some(Value::String(id)), None) => id,
            (None, None, Some((id, _))) => id.clone(),
            _ => return Err(anyhow::anyhow!("{}: give either id, or sql and database", at()).into()),
        };
        let mut r: QueryRule = serde_json::from_value(rule.into()).map_err(anyhow::Error::from).with_context(at)?;
        r.note = r.note.or(named.as_ref().map(|n| n.1.chars().take(200).collect()));
        may_block(&r.note, r.blocked)?;
        ids.push(id.to_lowercase());
        if rules.queries.insert(id.to_lowercase(), r).is_some() {
            return Err(anyhow::anyhow!("{}: another one has the same pattern, {id}", at()).into());
        }
    }
    let want: Vec<Change> = rules.changes().map(|c| c.check(a.postgresql())).collect::<Result<_>>()?;
    let said = Mutex::new(Value::Null);
    let decide = |r: &Rules, version| {
        let c = owned::replace(r, version, how, &owner, &want, q.take_over)?;
        *said.lock() = owned::differences(r, &c);
        Ok(c)
    };
    match a.edit(&decide).await {
        Ok(version) => {
            let v = json!({ "ok": true, "version": version, "changed": said.into_inner(), "query_ids": ids });
            Ok(Json(v).into_response())
        }
        Err(e) => match e.downcast::<Refused>() {
            Ok(r) if !r.conflicts.is_empty() => {
                let c: Vec<_> = r.conflicts.iter().map(|(p, o)| json!({ "rule": p, "owner": o })).collect();
                Ok((StatusCode::CONFLICT, Json(json!({ "error": r.why, "conflicts": c }))).into_response())
            }
            Ok(r) => Err(anyhow::Error::from(r).into()),
            Err(e) => Err(e.into()),
        },
    }
}

/// Everything about rules, to keep it or to take it elsewhere.
async fn export(State(all): S, uri: Uri) -> Out {
    let groups = chosen(&all, &uri)?;
    let one = |a: &Arc<App>| (a.cfg.cluster.clone(), json!({ "rules": a.policy.load().stored() }));
    Ok(Json(transfer::file(groups.iter().map(one).collect())))
}
/// Rules with the same names are replaced, others stay.
async fn import(State(all): S, uri: Uri, Json(f): Json<transfer::File>) -> Out {
    let groups = chosen(&all, &uri)?;
    let mut to = vec![];
    for (name, x) in f.groups(groups.iter().map(|a| a.cfg.cluster.clone()).collect())? {
        let a = groups.iter().find(|a| a.cfg.cluster == name).expect("only these");
        let live =
            x.rules.clone().changes().filter_map(|c| Key::of(&c)).any(|k| !x.rules.owners.contains_key(&k.path()));
        if live && !a.live_rules() {
            let why = format!("{name}: only rules with an owner can be imported (admin.live_rules = \"deny\")");
            return Err(Fail(StatusCode::FORBIDDEN, why));
        }
        to.push((a, x.rules));
    }
    let mut out = serde_json::Map::new();
    for (a, rules) in to {
        let said = Mutex::new(Value::Null);
        let decide = |r: &Rules, _| {
            let c = transfer::changes(r, &rules);
            *said.lock() = owned::differences(r, &c);
            Ok(c)
        };
        a.edit(&decide).await?;
        out.insert(a.cfg.cluster.clone(), said.into_inner());
    }
    Ok(Json(json!({ "ok": true, "changed": out })))
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct AskPurge {
    server_group: String,
}
/// Remove what FoundationDB has of a server group that is no longer there.
async fn purge(State(p): State<Process>, Json(q): Json<AskPurge>) -> Out {
    let Some(s) = &p.0.state else {
        return Err(Fail(StatusCode::BAD_REQUEST, "there is no FoundationDB to remove anything from".into()));
    };
    let name = &q.server_group;
    if p.0.groups.load().iter().any(|a| a.cfg.cluster == *name) {
        return Err(Fail(StatusCode::CONFLICT, format!("server group {name} is in use: this proxy serves it")));
    }
    let there = s.purge(Some(name)).await.map_err(|e| Fail(StatusCode::CONFLICT, format!("{e:#}")))?;
    Ok(Json(json!({ "ok": true, "removed": there })))
}

/// So that people recognize the query in the rules.
fn note_for(a: &App, id: &str) -> Option<String> {
    let i = u64::from_str_radix(id, 16).ok()?;
    a.reg.digests.get(&i).map(|d| d.text.chars().take(200).collect())
}
/// Without these, a session cannot work, or a transaction not end.
fn may_block(text: &Option<String>, blocked: bool) -> Result<(), Fail> {
    const NEEDED: [&str; 14] = [
        "begin",
        "start",
        "commit",
        "rollback",
        "abort",
        "end",
        "savepoint",
        "release",
        "set",
        "reset",
        "use",
        "discard",
        "deallocate",
        "close",
    ];
    let first = text.as_ref().and_then(|t| t.split(|c: char| !c.is_ascii_alphabetic()).next()).unwrap_or("");
    if blocked && NEEDED.iter().any(|n| first.eq_ignore_ascii_case(n)) {
        let why = format!("{first} controls sessions or transactions, which would not work any more without it");
        return Err(Fail(StatusCode::BAD_REQUEST, why));
    }
    Ok(())
}
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct FlushAsk {
    #[serde(default)]
    all: bool,
    table: Option<String>,
    query: Option<String>,
}
async fn flush(One(a): One, Json(f): Json<FlushAsk>) -> Out {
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

/// Prometheus text format. All lines of a metric must be together, also those of different server groups.
#[derive(Default)]
struct Page {
    metrics: Vec<String>,
    /// Where each metric is.
    at: HashMap<String, usize>,
    /// The one to add lines to.
    cur: usize,
    /// On every line, for proxies of several database clusters.
    cluster: String,
}
impl Page {
    fn head(&mut self, name: &str, kind: &str, help: &str) {
        self.cur = *self.at.entry(name.into()).or_insert_with(|| {
            self.metrics.push(format!("# HELP funcache_{name} {help}\n# TYPE funcache_{name} {kind}\n"));
            self.metrics.len() - 1
        });
    }
    fn line(&mut self, name: &str, labels: &[(&str, &str)], v: f64) {
        let out = &mut self.metrics[self.cur];
        *out += "funcache_";
        *out += name;
        let of = [("db_cluster", self.cluster.as_str())];
        let of = if self.cluster.is_empty() { &[][..] } else { &of[..] };
        if of.len() + labels.len() == 0 {
            *out += &format!(" {v}\n");
            return;
        }
        for (i, (k, x)) in of.iter().chain(labels).enumerate() {
            let x = x.replace('\\', "\\\\").replace('"', "\\\"").replace('\n', " ");
            *out += &format!("{}{k}=\"{x}\"", if i == 0 { '{' } else { ',' });
        }
        *out += "} ";
        *out += &format!("{v}\n");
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

async fn metrics(State(all): S) -> impl IntoResponse {
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], metrics_text(&all))
}

pub fn metrics_text(all: &[Arc<App>]) -> String {
    let mut p = Page::default();
    for a in all {
        p.cluster = a.cfg.cluster.clone();
        metrics_of(a, &mut p);
    }
    let names: Vec<&str> = all.iter().map(|a| a.cfg.cluster.as_str()).collect();
    // Of the process, not of a server group.
    p.cluster.clear();
    let e = &all[0].common.ending;
    p.one("draining", "gauge", "1 = this proxy is about to stop.", e.stopping() as u8 as f64);
    let n = |x: &std::sync::atomic::AtomicU64| x.load(Relaxed) as f64;
    p.split(
        "drained_connections_total",
        "how",
        "Connections ended because the proxy stops: they were idle, had finished their work, or had not in time.",
        &[("idle", n(&e.idle)), ("finished", n(&e.finished)), ("cut", n(&e.cut))],
    );
    problems(&mut p, &all[0].common, &names);
    p.metrics.concat()
}

/// Of the process, and how full it is.
fn memory(p: &mut Page) {
    p.head(
        "memory_bytes",
        "gauge",
        "Memory of this process, for all server groups: as the system counts it; in use by the program; overhead, which is \
         taken from the space for results; and with memory.limit, the limit and what counts for it.",
    );
    let limit = crate::limit::now();
    let all = [
        ("process", crate::memory::process()),
        ("in_use", crate::memory::allocated()),
        ("overhead", Some(crate::memory::overhead())),
        ("limit", limit.map(|l| l.0)),
        ("counted", limit.map(|l| l.1)),
    ];
    for (kind, n) in all {
        n.iter().for_each(|n| p.line("memory_bytes", &[("kind", kind)], *n as f64));
    }
}

/// A line for each code, also if there is none of it: then an alert is easy to write.
fn problems(p: &mut Page, c: &Common, groups: &[&str]) {
    let what = "How full the process is, from 0 to 1: the larger of processor time and connections, as parts of what it may use.";
    p.one("load", "gauge", what, crate::state::load(c));
    p.head("problems", "gauge", "Problems that exist now, as in GET /v1/state.");
    let all = c.about.problems();
    let mut line = |code: Code, group: Option<&str>| {
        let n =
            all.iter().filter(|x| x.code == code && (group.is_none() || x.server_group.as_deref() == group)).count();
        let name = code.name();
        let labels = [("code", name.as_str()), ("db_cluster", group.unwrap_or(""))];
        p.line("problems", &labels[..1 + group.is_some() as usize], n as f64);
    };
    for (code, of_group) in Code::ALL {
        match of_group {
            true => groups.iter().for_each(|g| line(code, Some(g))),
            false => line(code, None),
        }
    }
    p.head("certificate_expires_seconds", "gauge", "How long the certificate in this file is still valid.");
    for (file, left) in c.about.certificates() {
        p.line("certificate_expires_seconds", &[("file", &file)], left);
    }
}

/// Of a process that is only a cache node.
pub fn node_metrics(c: &Common, s: &crate::shared::store::Store) -> String {
    let mut p = Page::default();
    p.head("info", "gauge", "The version of FunCache.");
    p.line("info", &[("version", crate::version::VERSION), ("tree", crate::version::TREE)], 1.0);
    let (t, m) = (s.stats(""), &s.meters);
    let n = |x: &std::sync::atomic::AtomicU64| x.load(Relaxed) as f64;
    for (name, kind, help, v) in [
        ("node_bytes", "gauge", "Memory used for results.", t.bytes as f64),
        ("node_max_bytes", "gauge", "node.size", t.max_bytes as f64),
        ("node_entries", "gauge", "Results.", t.entries as f64),
        ("node_evicted_total", "counter", "Valid results that made room for others.", t.evicted as f64),
        ("node_connections", "gauge", "Connections of proxies and other cache nodes.", n(&m.connected)),
        ("node_handed_over_total", "counter", "Results given to other cache nodes.", n(&m.handed_over)),
        (
            "node_to_hand_over",
            "gauge",
            "Results that belong to other cache nodes and are still here.",
            n(&m.to_hand_over),
        ),
        ("node_foundationdb_available", "gauge", "1 if FoundationDB has answered lately.", n(&m.state_answers)),
        ("node_leaving", "gauge", "1 while the node hands over its results before it stops.", n(&m.leaving)),
    ] {
        p.one(name, kind, help, v);
    }
    memory(&mut p);
    problems(&mut p, c, &[]);
    p.metrics.concat()
}

fn metrics_of(a: &App, p: &mut Page) {
    p.head("info", "gauge", "The version of FunCache.");
    p.line("info", &[("version", crate::version::VERSION), ("tree", crate::version::TREE)], 1.0);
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
            p.head("shared_lookup_seconds", "histogram", "Time of one lookup in the shared cache.");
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
    if a.changes.on() && !a.changes.writes() {
        let (c, b) = (&a.changes, a.changes.beat());
        p.one(
            "changes_followed",
            "gauge",
            "1 if changes in the database are known, so that outdated results are not used.",
            c.working() as u8 as f64,
        );
        if let Some(ms) = c.delay_ms() {
            p.one(
                "changes_up_to_date_seconds",
                "gauge",
                "Since when this proxy last knew all changes. Normally about one second.",
                ms as f64 / 1000.0,
            );
        }
        if b.node == a.node {
            // From one proxy only, so that sums are right.
            p.count("changes_transactions_total", "Transactions read from the binary log or WAL.", b.transactions);
            p.count("changes_bytes_total", "Bytes read from the binary log or WAL.", b.bytes);
        }
        p.count(
            "changed_total",
            "Queries that went to the database because data had changed since the result was stored.",
            t.changed,
        );
        p.split(
            "changed_younger_total",
            "than",
            "How many of these results were younger than this: with it as min_ttl, they would have been used.",
            &["1s", "10s", "1m", "10m"].iter().zip(t.changed_age).map(|(k, n)| (*k, n as f64)).collect::<Vec<_>>(),
        );
        p.count(
            "unconfirmed_total",
            "Queries that went to the database because changes were not known and the result was older than \
             invalidation.fallback_ttl.",
            t.unconfirmed,
        );
    }
    if let Some(m) = &*a.mirror.load() {
        let f = m.figures();
        p.one("mirror_on", "gauge", "1 if SELECTs are mirrored to another server.", f.on as u8 as f64);
        p.head(
            "mirror_queries_total",
            "counter",
            "Mirrored queries that the other server has answered, with a result or an error.",
        );
        for s in &f.servers {
            for (result, n) in [("ok", s.finished - s.failed.min(s.finished)), ("error", s.failed)] {
                p.line("mirror_queries_total", &[("server", &s.address), ("result", result)], n as f64);
            }
        }
        let mut each = |name: &str, kind: &str, help: &str, f_: &dyn Fn(&crate::mirror::ServerFigures) -> f64| {
            p.head(name, kind, help);
            f.servers.iter().for_each(|s| p.line(name, &[("server", &s.address)], f_(s)));
        };
        each("mirror_seconds_total", "counter", "Time the other server spent on mirrored queries.", &|s| secs(s.us));
        each("mirror_connections", "gauge", "Connections for mirrored queries.", &|s| s.connections as f64);
        each(
            "mirror_available",
            "gauge",
            "1 if this server accepted the last connection for mirrored queries.",
            &|s| s.available as u8 as f64,
        );
        let [open, done, failed, us] = f.transactions;
        p.one("mirror_transactions_open", "gauge", "Mirrored transactions that are open now.", open as f64);
        p.split(
            "mirror_transactions_total",
            "result",
            "Mirrored transactions that have ended. error: BEGIN or COMMIT failed, or the connection was lost.",
            &[("ok", (done - failed.min(done)) as f64), ("error", failed as f64)],
        );
        p.one("mirror_transaction_seconds_total", "counter", "How long mirrored transactions were open.", secs(us));
        p.split(
            "mirror_dropped_total",
            "reason",
            "Queries that were not mirrored because the other server could not keep up or be reached.",
            &f.dropped,
        );
        p.split(
            "mirror_skipped_total",
            "reason",
            "Queries that are not mirrored because of what they do, such as SELECT ... FOR UPDATE.",
            &f.skipped,
        );
        p.one("mirror_running", "gauge", "Mirrored queries that run now.", f.running as f64);
        p.one("mirror_waiting", "gauge", "Mirrored queries that wait for a connection.", f.waiting as f64);
    }
    p.count("too_large_total", "Results larger than cache.max_result.", t.too_large);

    p.one("local_cache_bytes", "gauge", "Memory used by the results of this server group.", t.local_bytes as f64);
    if a.cfg.cache.compress != Compress::Off {
        p.one(
            "local_cache_compressed_entries",
            "gauge",
            "Of these results, how many are compressed.",
            t.local_packed as f64,
        );
        p.one("local_cache_saved_bytes", "gauge", "Memory saved by compressing results.", t.local_saved as f64);
        p.split(
            "compression_cpu_seconds_total",
            "work",
            "CPU time to compress results in the local cache, and to decompress them for clients.",
            &[("compress", t.pack_us as f64 / 1e6), ("decompress", t.unpack_ns as f64 / 1e9)],
        );
        p.count("decompressions_total", "Answers that had to be decompressed.", t.unpacked);
    }
    p.one("local_cache_entries", "gauge", "Results of this server group in the local cache.", t.local_entries as f64);
    p.head(
        "local_cache_max_bytes",
        "gauge",
        "Space for these results. Groups with the same value of the label cache use the same space.",
    );
    let cache = if a.own_local() { a.cfg.cluster.as_str() } else { "common" };
    p.line("local_cache_max_bytes", &[("cache", cache)], a.local().capacity() as f64);
    memory(p);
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
    if a.state.is_some() {
        p.one(
            "foundationdb_available",
            "gauge",
            "1 if FoundationDB answers, which holds rules, limits and the list of cache nodes.",
            a.state_answers.load(Relaxed) as u8 as f64,
        );
    }
    if let Some(s) = &a.shared {
        p.one(
            "shared_cache_available",
            "gauge",
            "1 if at least one cache node answers.",
            s.cluster.any_up() as u8 as f64,
        );
        let nodes = s.cluster.all();
        let mut each = |name: &str, kind: &str, help: &str, f: &dyn Fn(&crate::shared::Peer) -> f64| {
            p.head(name, kind, help);
            nodes.iter().for_each(|n| p.line(name, &[("cache_node", n.record.name())], f(n)));
        };
        each("cache_node_available", "gauge", "1 if this cache node answers.", &|n| n.up() as u8 as f64);
        each("cache_node_bytes", "gauge", "Memory used for results, of all server groups.", &|n| {
            n.stats.load().bytes as f64
        });
        each("cache_node_max_bytes", "gauge", "node.size", &|n| n.record.size as f64);
        each("cache_node_entries", "gauge", "Results.", &|n| n.stats.load().entries as f64);
        each("cache_node_evicted_total", "counter", "Valid results that made room for others.", &|n| {
            n.stats.load().evicted as f64
        });
        p.one(
            "cache_node_moved_results_total",
            "counter",
            "Results found at the node where they were before nodes came or went, for all server groups together.",
            s.cluster.moved_results.load(Relaxed) as f64,
        );
        p.one(
            "shared_cache_bytes",
            "gauge",
            "Results of this server group in the shared cache, compressed.",
            s.bytes.load(Relaxed) as f64,
        );
        p.one(
            "shared_cache_max_bytes",
            "gauge",
            "Memory of all cache nodes that answer, for all server groups together.",
            s.cluster.size() as f64,
        );
        if let Some(q) = a.quota.load().shared_size {
            p.one("shared_cache_quota_bytes", "gauge", "quota.shared_size of this server group.", q.0 as f64);
        }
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
            "Results kept out of the shared cache: the quota is used up, the TTL is below shared.min_ttl, or asking takes longer \
             than it saves (not_worth: neither asked nor stored).",
            &[
                ("full", t.shared_full as f64),
                ("short_ttl", t.shared_short_ttl as f64),
                ("not_worth", t.shared_not_worth as f64),
            ],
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

    let (running, allowed, waiting) = a.refreshes.state();
    p.split(
        "refresh_queue",
        "state",
        "Refreshes now. allowed: how many may run at once, which follows the speed of the database.",
        &[("running", running as f64), ("allowed", allowed as f64), ("waiting", waiting as f64)],
    );
    p.one(
        "refresh_slowdown",
        "gauge",
        "How long refreshes take lately, compared with the best run of the same queries: 1 = the database is quiet.",
        a.refreshes.slowdown(),
    );
    p.one(
        "refresh_saturation",
        "gauge",
        "Do queries take longer the more of them run? 0 = no, 1 = twice as many take twice as long: the database is full.",
        a.refreshes.saturation(),
    );

    let c = connections(a);
    p.one("connections_open", "gauge", "Client connections.", c.clients as f64);
    p.split(
        "connections",
        "state",
        "Client connections now. active: waiting for an answer or receiving it. in_transaction: idle, with a \
         transaction or table locks open.",
        &[("active", c.active as f64), ("in_transaction", c.in_transaction as f64), ("idle", c.idle() as f64)],
    );
    p.one("database_connections_open", "gauge", "Connections to all servers, for whatever purpose.", c.back as f64);
    p.split(
        "database_connections",
        "state",
        "Connections to all servers now. active: a command is running, or its answer is being passed on. \
         in_transaction: held by a client that is idle in a transaction. pool: free for new clients.",
        &[
            ("active", c.back_active as f64),
            ("in_transaction", c.in_transaction as f64),
            ("pool", c.pool as f64),
            ("idle", c.back_idle() as f64),
        ],
    );
    p.count("connections_total", "Client connections since the start.", t.connections);
    let max = a.quota.load().max_connections.unwrap_or(a.cfg.max_connections);
    p.one(
        "connections_max",
        "gauge",
        "Limit of client connections: the quota of the group, or max_connections.",
        max as f64,
    );
    p.count("connections_refused_total", "Clients refused because of too many connections.", t.too_many_connections);
    let units = |n: u64| n as f64 / 1000.0;
    let help = "What the proxy did for clients, in units of a small answer from local memory.";
    p.one("request_units_total", "counter", help, units(t.units));
    if let Some(r) = a.limit.rate() {
        p.one("request_units_limit", "gauge", "Limit of the server group, per second.", units(r.earn as u64));
        let saved = units(a.limit.saved_up().unwrap_or(0));
        p.one("request_units_saved_up", "gauge", "Unused units that are left for a burst.", saved);
    }
    p.count("limit_waits_total", "Queries that waited because of a limit of request units.", t.waited);
    p.one("limit_wait_seconds_total", "counter", "How long they waited.", secs(t.waited_us));
    let q = a.quota.load();
    for (what, v) in [
        ("running", q.database_running.map(|n| n as f64)),
        ("queries_per_second", q.database_queries.map(|n| n as f64)),
        ("seconds_per_second", q.database_time),
        ("timeout_seconds", q.database_timeout.map(|t| t.0 as f64 / 1000.0)),
    ] {
        if let Some(v) = v {
            p.one(&format!("database_limit_{what}"), "gauge", "Limit of the server group for the database.", v);
        }
    }
    if a.db.slots.on() {
        let (running, waiting) = a.db.slots.now();
        p.one(
            "database_queries_running",
            "gauge",
            "Queries running on the database, with database_running.",
            running as f64,
        );
        p.one(
            "database_queries_waiting",
            "gauge",
            "Queries waiting for their turn, with database_running.",
            waiting as f64,
        );
    }
    p.count("database_limit_waits_total", "Queries that waited because of a limit of the database.", t.db_waited);
    p.one("database_limit_wait_seconds_total", "counter", "How long they waited.", secs(t.db_waited_us));
    p.count("database_limit_refused_total", "Queries that failed after waiting for database_wait.", t.db_refused);
    p.count("database_timeouts_total", "Queries that the server ended because of database_timeout.", t.db_timed_out);
    p.count("database_would_wait_total", "With database_trial: queries that would have waited.", t.db_would_wait);
    let help = "Queries that ran longer than database_timeout, with database_trial or because MySQL ends only SELECT.";
    p.count("database_overran_total", help, t.db_overran);
    p.count("login_failures_total", "Refused logins.", t.auth_failed);
    p.one("pool_idle_connections", "gauge", "Database connections waiting in the pool.", a.backend.idle_len() as f64);
    let v = a.backend.servers.now();
    let servers = a.backend.servers.servers.load();
    let is = |x: &Arc<Server>, s: &Arc<Server>| Arc::ptr_eq(x, s);
    let mut each = |name: &str, kind: &str, help: &str, f: &dyn Fn(&Arc<Server>) -> Option<f64>| {
        p.head(name, kind, help);
        servers.iter().for_each(|s| f(s).into_iter().for_each(|x| p.line(name, &[("server", &s.address)], x)));
    };
    each("server_primary", "gauge", "1 for the server that takes the writes.", &|s| {
        Some(v.primary.as_ref().is_some_and(|p| is(p, s)) as u8 as f64)
    });
    each("server_readable", "gauge", "1 for replicas that get sessions of the read port.", &|s| {
        Some(v.reads.iter().any(|r| is(r, s)) as u8 as f64)
    });
    each("server_sessions", "gauge", "Client sessions on the server.", &|s| Some(s.sessions.load(Relaxed) as f64));
    each("server_connections_open", "gauge", "Connections to the server, for whatever purpose.", &|s| {
        Some(s.open.load(Relaxed) as f64)
    });
    each("server_connections_active", "gauge", "Those with a command running now.", &|s| {
        Some(s.active.load(Relaxed) as f64)
    });
    each("server_connects_total", "counter", "Connections opened to the server.", &|s| {
        Some(s.connects.load(Relaxed) as f64)
    });
    if a.backend.servers.monitored() {
        each("server_up", "gauge", "1 if the server answers the monitoring user.", &|s| {
            Some(s.seen.load().facts.is_some() as u8 as f64)
        });
        each(
            "server_lag_seconds",
            "gauge",
            "Replication lag towards the server's own source; none if unknown.",
            &|s| Some(s.seen.load().facts.as_ref()?.lag_ms? as f64 / 1000.0),
        );
    }
    p.count("pool_reused_total", "Logins that used a pooled connection.", t.pool_reused);
    p.one("query_patterns", "gauge", "Query patterns seen.", a.reg.digests.len() as f64);

    let users = a.tenants.all.iter().map(|t| (t.usage(), t.clone()));
    let users = stats::busiest(users, a.cfg.stats.metrics_users, |(u, t)| (&t.recent, u.units));
    if !users.is_empty() {
        type Get = fn(&UsageCounts, &Tenant) -> f64;
        let each: [(&str, &str, &str, Get); 20] = [
            ("queries_total", "counter", "Queries.", |u, _| u.queries as f64),
            ("request_units_total", "counter", "Request units.", |u, _| u.units as f64 / 1000.0),
            ("from_cache_total", "counter", "Queries answered without the database.", |u, _| u.from_cache as f64),
            ("database_seconds_total", "counter", "Database time, refreshes included.", |u, _| secs(u.backend_us)),
            ("database_saved_seconds_total", "counter", "Database time that the cache avoided.", |u, _| {
                secs(u.saved_us)
            }),
            ("sent_bytes_total", "counter", "Bytes sent to clients.", |u, _| u.sent_bytes as f64),
            ("local_cache_bytes", "gauge", "Memory used by results.", |u, _| u.local_bytes as f64),
            ("evicted_total", "counter", "Results removed before their time to make room.", |u, _| u.evicted as f64),
            ("shared_cache_bytes", "gauge", "Size in the shared cache, compressed.", |_, t| {
                t.shared_bytes.load(Relaxed) as f64
            }),
            (
                "shared_not_stored_total",
                "counter",
                "Results kept out of the shared cache because the quota is used up.",
                |u, _| u.not_stored as f64,
            ),
            ("connections_open", "gauge", "Client connections.", |_, t| t.open.load(Relaxed) as f64),
            ("connections_refused_total", "counter", "Refused because of the quota.", |u, _| u.refused as f64),
            ("limit_waits_total", "counter", "Queries that waited because of a limit of request units.", |u, _| {
                u.waited as f64
            }),
            ("limit_wait_seconds_total", "counter", "How long they waited.", |u, _| secs(u.waited_us)),
            (
                "database_limit_waits_total",
                "counter",
                "Queries that waited because of a limit of the database.",
                |u, _| u.db_waited as f64,
            ),
            ("database_limit_wait_seconds_total", "counter", "How long they waited.", |u, _| secs(u.db_waited_us)),
            (
                "database_limit_refused_total",
                "counter",
                "Queries that failed after waiting for database_wait.",
                |u, _| u.db_refused as f64,
            ),
            (
                "database_timeouts_total",
                "counter",
                "Queries that the server ended because of database_timeout.",
                |u, _| u.db_timed_out as f64,
            ),
            ("database_would_wait_total", "counter", "With database_trial: queries that would have waited.", |u, _| {
                u.db_would_wait as f64
            }),
            ("database_overran_total", "counter", "Queries that ran longer than database_timeout.", |u, _| {
                u.db_overran as f64
            }),
        ];
        for (name, kind, help, get) in each {
            let name = format!("user_{name}");
            p.head(
                &name,
                kind,
                &format!("By user, for the {} with the most request units lately. {help}", a.cfg.stats.metrics_users),
            );
            users.iter().for_each(|(u, t)| p.line(&name, &[("user", &t.name)], get(u, t)));
        }
    }

    let all = a.reg.digests.iter().map(|d| d.clone());
    let rows = stats::busiest(all, a.cfg.stats.metrics_queries, |d| (&d.recent, d.load_us()));
    let rows: Vec<Row> = rows.iter().map(|d| d.row()).collect();
    if !rows.is_empty() {
        p.head(
            "query_info",
            "gauge",
            "Text of the query patterns with the most database time lately, with and without the cache.",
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
        if a.changes.on() {
            each(
                "query_changed_total",
                "Calls that went to the database because data had changed since the result was stored.",
                "",
                &[("", |c| c.changed as f64)],
            );
        }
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
}
