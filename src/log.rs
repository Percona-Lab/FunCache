//! The log: text for people, or with `FUNCACHE_LOG_FORMAT=json` an object in each line. What it says more there, such as
//! the server group or the user, comes from the task that writes, or is given with the message.

use parking_lot::Mutex;
use serde_json::{Map, Value};
use std::fmt;
use std::future::Future;
use std::sync::OnceLock;
use tracing::field::{Field, Visit};
use tracing::{Event, Subscriber};
use tracing_subscriber::fmt::{FmtContext, FormatEvent, FormatFields, format};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::registry::LookupSpan;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, reload};

/// What a task works for.
#[derive(Default)]
struct About {
    server_group: String,
    user: String,
    connection: u32,
}
tokio::task_local! {
    static ABOUT: Mutex<About>;
}

/// Everything in there is about this server group.
pub fn of_group<F: Future>(group: &str, f: F) -> impl Future<Output = F::Output> + use<F> {
    ABOUT.scope(About { server_group: group.into(), ..Default::default() }.into(), f)
}
/// The same for what is not a future, but starts some with `spawn`.
pub fn in_group<R>(group: &str, f: impl FnOnce() -> R) -> R {
    ABOUT.sync_scope(About { server_group: group.into(), ..Default::default() }.into(), f)
}
/// A task for the same server group.
pub fn spawn<F: Future<Output: Send> + Send + 'static>(f: F) -> tokio::task::JoinHandle<F::Output> {
    let group = ABOUT.try_with(|a| a.lock().server_group.clone()).unwrap_or_default();
    tokio::spawn(of_group(&group, f))
}
/// A session knows more with time.
pub fn session(group: &str, user: &str, connection: u32) {
    let _ = ABOUT.try_with(|a| {
        let mut a = a.lock();
        (a.server_group, a.user, a.connection) = (group.into(), user.into(), connection);
    });
}

/// These are not in the text, where the message says them.
const ONLY_JSON: [&str; 2] = ["server", "cache_node"];

struct Json;
#[derive(Default)]
struct Parts(Map<String, Value>);
impl Visit for Parts {
    fn record_debug(&mut self, f: &Field, v: &dyn fmt::Debug) {
        self.0.insert(f.name().into(), format!("{v:?}").into());
    }
    fn record_str(&mut self, f: &Field, v: &str) {
        self.0.insert(f.name().into(), v.into());
    }
    fn record_u64(&mut self, f: &Field, v: u64) {
        self.0.insert(f.name().into(), v.into());
    }
    fn record_i64(&mut self, f: &Field, v: i64) {
        self.0.insert(f.name().into(), v.into());
    }
    fn record_bool(&mut self, f: &Field, v: bool) {
        self.0.insert(f.name().into(), v.into());
    }
}
impl<S: Subscriber + for<'a> LookupSpan<'a>, N: for<'a> FormatFields<'a> + 'static> FormatEvent<S, N> for Json {
    fn format_event(&self, _: &FmtContext<'_, S, N>, mut w: format::Writer<'_>, e: &Event<'_>) -> fmt::Result {
        let mut p = Parts::default();
        e.record(&mut p);
        let m = &mut p.0;
        let _ = ABOUT.try_with(|a| {
            let a = a.lock();
            for (k, v) in [("server_group", &a.server_group), ("user", &a.user)] {
                if !v.is_empty() {
                    m.entry(k).or_insert_with(|| v.as_str().into());
                }
            }
            if a.connection > 0 {
                m.insert("connection".into(), a.connection.into());
            }
        });
        let meta = e.metadata();
        let now = crate::stats::now_ms();
        m.insert("time".into(), crate::usage::rfc3339_ms(now).into());
        m.insert("level".into(), meta.level().as_str().to_lowercase().into());
        m.insert("module".into(), meta.target().into());
        writeln!(w, "{}", Value::from(p.0))
    }
}

type Change = Box<dyn Fn(EnvFilter) -> Result<(), reload::Error> + Send + Sync>;
static CHANGE: OnceLock<Change> = OnceLock::new();
static FILTER: Mutex<String> = Mutex::new(String::new());

pub fn start() -> anyhow::Result<()> {
    let text = std::env::var("FUNCACHE_LOG").unwrap_or_default();
    let (text, filter) = match EnvFilter::try_new(&text) {
        Ok(f) if !text.is_empty() => (text, f),
        _ => ("info".into(), "info".into()),
    };
    *FILTER.lock() = text;
    let (filter, handle) = reload::Layer::new(filter);
    let _ = CHANGE.set(Box::new(move |f| handle.reload(f)));
    let all = tracing_subscriber::registry().with(filter);
    let out = tracing_subscriber::fmt::layer().with_writer(std::io::stderr);
    match std::env::var("FUNCACHE_LOG_FORMAT").unwrap_or_default().as_str() {
        "json" => all.with(out.event_format(Json)).init(),
        "" | "text" => {
            let fields = format::debug_fn(|w, f, v| match f.name() {
                "message" => write!(w, "{v:?}"),
                n if ONLY_JSON.contains(&n) => Ok(()),
                n => write!(w, " {n}={v:?}"),
            });
            all.with(out.fmt_fields(fields)).init()
        }
        other => anyhow::bail!("FUNCACHE_LOG_FORMAT: {other:?} is neither text nor json"),
    }
    Ok(())
}
pub fn filter() -> String {
    FILTER.lock().clone()
}
/// Until the next restart.
pub fn set_filter(text: &str) -> anyhow::Result<()> {
    anyhow::ensure!(!text.trim().is_empty(), "no filter: use for example info, or info,funcache=debug");
    let f = EnvFilter::try_new(text)?;
    let change = CHANGE.get().ok_or_else(|| anyhow::anyhow!("there is no log"))?;
    change(f)?;
    *FILTER.lock() = text.into();
    tracing::info!("the log has {text} from now on");
    Ok(())
}
