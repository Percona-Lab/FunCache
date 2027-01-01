//! Health checks for whoever starts and stops FunCache: Kubernetes, a load balancer, a script. A port of its own without
//! a password, and nothing confidential there.
//!
//! It runs in a thread of its own, so that it can tell when the others are stuck, and answers also when they have much
//! to do.

use crate::config::Config;
use crate::mysql::tls::https;
use crate::stats::now_ms;
use anyhow::{Context, Result};
use arc_swap::ArcSwapOption;
use axum::http::{StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::{Json, Router, extract::State, routing::get};
use parking_lot::Mutex;
use serde_json::json;
use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

/// Without a sign of life from the other threads for this long, they are stuck.
const STUCK: Duration = Duration::from_secs(20);

pub type Metrics = Box<dyn Fn() -> String + Send + Sync>;
pub type Show = Box<dyn Fn() -> serde_json::Value + Send + Sync>;

pub struct Health {
    start: Instant,
    /// Milliseconds after the start: the last sign of life.
    beat: AtomicU64,
    /// Why nobody should come here now. None = come.
    not_yet: Mutex<BTreeSet<&'static str>>,
    /// Set when there is something to tell.
    pub metrics: OnceLock<Metrics>,
    /// Only of a cache node: a proxy shows it on its admin port.
    pub state: OnceLock<Show>,
    /// Of this port.
    pub tls: crate::https::Current,
}

impl Health {
    /// Not ready at first. To be called in the runtime that is watched.
    pub fn start(cfg: &Config) -> Result<Arc<Self>> {
        let h = Arc::new(Health {
            start: Instant::now(),
            beat: AtomicU64::new(0),
            not_yet: Mutex::new(["starting"].into()),
            metrics: OnceLock::new(),
            state: OnceLock::new(),
            tls: Arc::new(ArcSwapOption::new(https(&cfg.health.tls).context("health.tls")?)),
        });
        let Some(listen) = cfg.health.listen.clone() else { return Ok(h) };
        let l = std::net::TcpListener::bind(&listen).with_context(|| format!("health.listen {listen}"))?;
        l.set_nonblocking(true)?;
        let me = h.clone();
        tokio::spawn(async move {
            loop {
                me.beat.store(me.start.elapsed().as_millis() as u64, Relaxed);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        });
        let mut r = Router::new().route("/livez", get(livez)).route("/readyz", get(readyz));
        if cfg.health.metrics {
            r = r.route("/metrics", get(metrics)).route("/v1/state", get(state));
        }
        let r = r.with_state(h.clone());
        let tls = h.tls.clone();
        let rt = tokio::runtime::Builder::new_current_thread().enable_all().build()?;
        std::thread::Builder::new().name("health".into()).spawn(move || {
            rt.block_on(async move {
                let Ok(l) = tokio::net::TcpListener::from_std(l) else { return };
                let _ = axum::serve(crate::https::Listener::new(l, tls), r).await;
            })
        })?;
        tracing::info!("health checks on {listen}");
        Ok(h)
    }

    pub fn wait_for(&self, why: &'static str) {
        self.not_yet.lock().insert(why);
    }
    pub fn done(&self, why: &'static str) {
        self.not_yet.lock().remove(why);
    }
    /// This reason is over, and now it is another one. Nothing happens if nobody waits for the first.
    pub fn next(&self, why: &'static str, then: &'static str) {
        let mut all = self.not_yet.lock();
        if all.remove(why) {
            all.insert(then);
        }
    }
    pub fn reasons(&self) -> Vec<&'static str> {
        self.not_yet.lock().iter().copied().collect()
    }
}

type S = State<Arc<Health>>;

async fn livez(State(h): S) -> Response {
    let quiet = h.start.elapsed().saturating_sub(Duration::from_millis(h.beat.load(Relaxed)));
    if quiet < STUCK {
        return Json(json!({ "alive": true })).into_response();
    }
    let why = format!("nothing has moved for {} s", quiet.as_secs());
    (StatusCode::SERVICE_UNAVAILABLE, Json(json!({ "alive": false, "reasons": [why] }))).into_response()
}

async fn readyz(State(h): S) -> Response {
    let why = h.reasons();
    let code = if why.is_empty() { StatusCode::OK } else { StatusCode::SERVICE_UNAVAILABLE };
    (code, Json(json!({ "ready": why.is_empty(), "reasons": why }))).into_response()
}

async fn state(State(h): S) -> Response {
    match h.state.get() {
        Some(s) => Json(s()).into_response(),
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn metrics(State(h): S) -> Response {
    let text = h.metrics.get().map(|m| m()).unwrap_or_default();
    ([(header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")], text).into_response()
}

/// Says something at once, and then once per minute, while something does not work that is tried again and again.
#[derive(Default)]
pub struct Patience {
    said: u64,
    tries: u32,
}
impl Patience {
    /// Waits longer each time, up to 5 s.
    pub async fn wait(&mut self, what: &str, e: &anyhow::Error) {
        let now = now_ms();
        if self.said + 60_000 < now {
            tracing::warn!("{what}: {e:#}; will keep trying");
            self.said = now;
        }
        tokio::time::sleep(Duration::from_millis((250 << self.tries.min(5)).min(5_000))).await;
        self.tries += 1;
    }
}
