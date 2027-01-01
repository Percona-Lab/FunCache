//! Refreshes popular results shortly before they expire, so nobody has to wait for them.

use crate::app::{Acquired, App, Job, Msg};
use crate::cache::{Cmd, Entry, Join, Key, Local, Outcome, Spec, Stored, Times};
use crate::config::Compress;
use crate::limit::Stage;
use crate::limiter::Work;
use crate::live::Live;
use crate::log_in;
use crate::mysql::backend::{BackConn, Exec, replay, rerun, reset};
use crate::mysql::wire::status;
use crate::sharing::Avg;
use crate::stats::{add, inc, now_ms};
use crate::trace::Event;
use anyhow::Result;
use parking_lot::Mutex;
use std::collections::{BTreeSet, BinaryHeap, HashSet};
use std::ops::Bound;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::{Duration, Instant};

/// Time-ordered lists of results: those to look at, because their refresh may be due, and those that only expire. When a
/// great many expire together, the refreshes do not have to wait for them.
#[derive(Default)]
pub struct Scheduler {
    look: Mutex<BTreeSet<Item>>,
    end: Mutex<BTreeSet<Item>>,
}

/// 16 bytes for each result: the tick and the last bits of the time when the result was created, and the hash of its key.
type Item = (u64, u64);
const CREATED: u32 = 24;
fn item(tick: u64, e: &Entry) -> Item {
    (tick << CREATED | e.s.created & ((1 << CREATED) - 1), Local::hash(e))
}
fn same(e: &Entry, i: u64) -> bool {
    (e.s.created ^ i) & ((1 << CREATED) - 1) == 0
}
fn find(local: &Local, i: &Item) -> Option<Arc<Entry>> {
    local.peek_hash(i.1, |e| same(e, i.0))
}

const TICK_MS: u64 = 5;

/// So many at a time: every new result needs the lock.
const BATCH: usize = 256;

/// The next ones of a list whose time has come.
fn due(list: &Mutex<BTreeSet<Item>>, now: u64) -> Vec<Item> {
    let end = (now / TICK_MS + 1) << CREATED;
    let mut l = list.lock();
    std::iter::from_fn(|| l.first().is_some_and(|i| i.0 < end).then(|| l.pop_first()).flatten()).take(BATCH).collect()
}

impl Scheduler {
    fn look(&self, when: u64, e: &Entry) {
        self.look.lock().insert(item(when / TICK_MS + 1, e));
    }
    fn end(&self, e: &Entry) {
        self.end.lock().insert(item(e.s.expires / TICK_MS + 1, e));
    }
    pub fn len(&self) -> usize {
        self.look.lock().len() + self.end.lock().len()
    }
    /// Forget results that were evicted. Without this, those with a long TTL would pile up here.
    fn clean(&self, keep: impl Fn(&Item) -> bool) {
        for list in [&self.look, &self.end] {
            // Step by step: with millions it takes long, and refreshes go on meanwhile.
            let mut after = Bound::Unbounded;
            loop {
                let mut some: Vec<Item> = list.lock().range((after, Bound::Unbounded)).take(BATCH).copied().collect();
                let Some(last) = some.last() else { break };
                after = Bound::Excluded(*last);
                some.retain(|i| !keep(i));
                let mut l = list.lock();
                some.iter().for_each(|i| _ = l.remove(i));
            }
        }
    }
}

/// A refresh that is due.
struct Due {
    /// How many clients would wait at once if the result were missing: its requests per second × the seconds it takes.
    /// Also the waiting that a second of database time saves.
    value: f64,
    since: Instant,
    /// When the result was created.
    created: u64,
    key: Key,
}
impl Ord for Due {
    fn cmp(&self, o: &Self) -> std::cmp::Ordering {
        self.value.total_cmp(&o.value).then(o.since.cmp(&self.since))
    }
}
impl PartialOrd for Due {
    fn partial_cmp(&self, o: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(o))
    }
}
impl PartialEq for Due {
    fn eq(&self, o: &Self) -> bool {
        self.cmp(o).is_eq()
    }
}
impl Eq for Due {}

/// Refreshes that wait for their turn, the most useful first, and how many may run at once.
///
/// That number follows the database: it grows as long as queries take as long as usual, and shrinks when they do not.
pub struct Queue {
    q: Mutex<Waiting>,
    c: Live<crate::config::Prefetch>,
    /// The time of the latest refreshes, and what they would have taken if each had been as fast as the best run of the
    /// same query lately. Their ratio shows how busy the database is.
    took: Avg,
    best: Avg,
    /// Does a query take longer when more run at once? Sums for the slope of a line through the pairs of runs, both on a
    /// logarithmic scale.
    more: Avg,
    longer: Avg,
}
struct Waiting {
    due: BinaryHeap<Due>,
    /// In `due`.
    keys: HashSet<(Key, u64)>,
    running: usize,
    limit: f64,
    /// So many that are still to end have run with a higher limit, and say nothing about the present one.
    old: usize,
}

/// To start with, and at least: what is not refreshed in time, clients run themselves, so waiting longer saves nothing.
const FEW: f64 = 4.0;

impl Queue {
    pub fn new(c: &crate::config::Prefetch) -> Self {
        let w = Waiting {
            due: Default::default(),
            keys: Default::default(),
            running: 0,
            limit: FEW.min(c.concurrency.max(1) as f64),
            old: 0,
        };
        Queue {
            q: Mutex::new(w),
            c: Live::new(c.clone()),
            took: Avg::default(),
            best: Avg::default(),
            more: Avg::default(),
            longer: Avg::default(),
        }
    }
    fn most(&self) -> usize {
        self.c.concurrency.max(1)
    }
    pub fn set(&self, c: &crate::config::Prefetch) {
        self.c.set(c.clone());
        let mut q = self.q.lock();
        q.limit = q.limit.min(self.most() as f64);
    }
    fn push(&self, d: Due) {
        let mut q = self.q.lock();
        if q.keys.insert((d.key, d.created)) {
            q.due.push(d);
        }
    }
    /// The next one, if another may run now.
    fn take(&self) -> Option<Due> {
        let mut q = self.q.lock();
        if q.running >= q.limit as usize {
            return None;
        }
        let d = q.due.pop()?;
        q.keys.remove(&(d.key, d.created));
        q.running += 1;
        Some(d)
    }
    /// Compare a run with the one before and the best one of the same query. Returns the best one for the next time.
    fn compare(&self, x: &Exec, before: &Entry) -> u64 {
        // A fraction of a millisecond says nothing about the load.
        const NOISE: f64 = 300.0;
        let (us, last, best) = (x.us, before.s.runtime_us, before.best_us);
        self.took.add(us as f64 + NOISE, 32.0);
        self.best.add(best as f64 + NOISE, 32.0);
        if x.load > 0.0 && before.load > 0.0 {
            let more = (x.load as f64 / before.load as f64).ln();
            let longer = ((us as f64 + NOISE) / (last as f64 + NOISE)).ln();
            self.more.add(more * more, 64.0);
            self.longer.add(more * longer, 64.0);
        }
        // Slowly forgotten: the data may have grown.
        us.min(best + best / 20 + 1)
    }
    /// 0 = queries do not get in each other's way, 1 = twice as many take twice as long: the database does not get more
    /// done. This needs no knowledge of how fast it is when it has little to do.
    pub fn saturation(&self) -> f64 {
        // As if there had been a few pairs that show nothing.
        self.more.get().zip(self.longer.get()).map_or(0.0, |(m, l)| (l / (m + 0.02)).clamp(0.0, 1.0))
    }
    fn overloaded(&self) -> bool {
        self.saturation() > self.c.max_saturation || self.slowdown() > self.c.max_slowdown.max(1.0)
    }
    /// How much longer refreshes take than they would on a quiet database.
    pub fn slowdown(&self) -> f64 {
        self.took.get().zip(self.best.get()).map_or(1.0, |(t, b)| t / b)
    }
    /// One has ended. `ran`: on the database.
    fn done(&self, ran: bool, overloaded: bool) {
        let mut q = self.q.lock();
        q.running -= 1;
        if !ran {
            return;
        }
        if overloaded {
            if q.old == 0 {
                // From what really ran: a limit out of reach would not change anything.
                let now = q.limit.min(q.running as f64 + 1.0).max(1.0);
                (q.old, q.limit) = (now as usize, (now * 0.7).max(FEW.min(self.most() as f64)));
            } else {
                q.old -= 1;
            }
        } else if !q.due.is_empty() {
            q.old = q.old.saturating_sub(1);
            // Only if more are waiting: otherwise nothing is known about a higher number.
            q.limit = (q.limit + 1.0 / q.limit).min(self.most() as f64);
        }
    }
    /// Now running, allowed, waiting.
    pub fn state(&self) -> (usize, usize, usize) {
        let q = self.q.lock();
        (q.running, q.limit as usize, q.due.len())
    }
}

/// How long before expiry the refresh starts: enough for a few runs of the query, at most half the TTL.
/// Not earlier when many are waiting: each result would be refreshed more often, and even more would wait.
fn lead(s: &Times) -> u64 {
    let ttl = s.expires.saturating_sub(s.created);
    (ttl / 10).max(3 * s.runtime_us / 1000 + 10).min(ttl / 2)
}

/// Put a result into the local tier.
pub fn insert(app: &App, e: Arc<Entry>, prefetch: Option<bool>) {
    let now = now_ms();
    if e.s.expires <= now {
        return;
    }
    let want = app.cfg.prefetch.enabled && prefetch != Some(false);
    let at = if want { (e.s.expires - lead(&e.s)).max(now) } else { e.s.expires };
    // If the data has changed by then, the result ends at the minimum TTL: refresh it for that.
    let at = if want { min_end(app, &e).map_or(at, |m| m.min(at).max(now)) } else { at };
    e.want(want);
    crate::trace::stored(&e, e.is_refresh());
    app.local().insert(&crate::pack::for_local(app, &e), app.cost_us(&e));
    // Only now: what is in the lists and not in the cache is taken for evicted.
    if want { app.sched.look(at, &e) } else { app.sched.end(&e) }
}

/// Shortly before the end of the minimum TTL.
fn min_end(app: &App, e: &Entry) -> Option<u64> {
    let min = e.spec.mins.least;
    (app.changes.on() && min > 0).then(|| {
        // Not earlier than necessary: this decides how often the query runs.
        let lead = (min / 10).max(3 * e.s.runtime_us / 2000 + 20).min(min / 2);
        e.s.created + min - lead
    })
}

/// In a thread of its own: with millions of results there are times with much to do, and a task that does not pause for
/// long holds up connections.
pub fn run(app: Arc<App>) {
    let mut tick = 0u64;
    while !app.gone() {
        tick += 1;
        std::thread::sleep(Duration::from_millis(TICK_MS));
        // It asks each part of the cache.
        if app.cfg.cache.compress == Compress::Auto && tick.is_multiple_of((app.local().parts() as u64 / 64).max(1)) {
            app.local().measure(app.cfg.cache.compress_when_full);
        }
        loop {
            let now = now_ms();
            let look = due(&app.sched.look, now);
            if look.is_empty() {
                break;
            }
            for i in look {
                // Not found: evicted, so not popular enough. Different: already replaced by a newer result.
                if let Some(e) = find(&app.local(), &i) {
                    due_now(&app, &e, now);
                }
            }
            dispatch(&app);
        }
        dispatch(&app);
    }
}

/// Remove what has expired. In another thread, as millions may expire at once, and refreshes must not be late for that.
pub fn expire(app: Arc<App>) {
    // What goes together is found faster.
    const MANY: usize = 64 * BATCH;
    let mut tick = 0u64;
    while !app.gone() {
        tick += 1;
        std::thread::sleep(Duration::from_millis(TICK_MS));
        loop {
            let (now, mut list) = (now_ms(), vec![]);
            while list.len() < MANY {
                let some = due(&app.sched.end, now);
                if some.is_empty() {
                    break;
                }
                list.extend(some.into_iter().map(|(t, hash)| (hash, t)));
            }
            if list.is_empty() {
                break;
            }
            let gone = app.local().remove_all(&mut list, |e, t| same(e, *t) && e.s.expires <= now);
            gone.iter().for_each(|e| expired(&app, e));
        }
        // The sum of what all threads counted: not at each tick.
        if tick.is_multiple_of(20) && app.sched.len() > app.reg.stripes.totals().local_entries as usize * 5 / 4 + 1000 {
            app.sched.clean(|i| find(&app.local(), i).is_some());
        }
    }
}

fn expired(app: &App, e: &Entry) {
    let t = app.reg.t();
    inc(&t.expired);
    // It was popular, and the next client has to wait.
    if e.wanted() && e.hits() >= app.cfg.prefetch.min_hits {
        inc(&t.refresh_missed);
        inc(&e.spec.digest.c.refresh_missed);
        add(&t.refresh_missed_us, e.s.runtime_us);
        add(&e.spec.digest.c.refresh_missed_us, e.s.runtime_us);
    }
}

fn due_now(app: &App, e: &Arc<Entry>, now: u64) {
    let (key, created) = (e.key, e.s.created);
    if e.s.expires <= now {
        if let Some(e) = app.local().remove(&key, created) {
            expired(app, &e);
        }
    } else if now + TICK_MS < e.s.expires - lead(&e.s) && !app.changes.any(e) {
        // Looked at for its minimum TTL, but nothing has changed.
        app.sched.look(e.s.expires - lead(&e.s), e);
    } else {
        app.sched.end(e);
        if app.cfg.prefetch.enabled
            && e.hits() >= app.cfg.prefetch.min_hits
            && now.saturating_sub(e.s.client_run) < app.cfg.prefetch.max_age.0
        {
            let value = e.per_second() * e.s.runtime_us as f64 / 1e6;
            app.refreshes.push(Due { value, since: Instant::now(), created, key });
        }
    }
}

/// Start refreshes, as many as may run now.
fn dispatch(app: &Arc<App>) {
    while let Some(d) = app.refreshes.take() {
        let turn = Turn { app: app.clone(), ran: false };
        let e = app.local().peek(&d.key).filter(|e| e.s.created == d.created && e.s.expires > now_ms());
        let Some(e) = e else { continue };
        let app = app.clone();
        tokio::spawn(async move {
            let mut turn = turn;
            let next = refresh(&app, &e, &mut turn.ran).await;
            drop(turn);
            if let Next::Retry = next {
                let pause = (lead(&e.s) / 8).max(TICK_MS);
                app.sched.look((now_ms() + pause).min(e.s.expires), &e);
            }
            // Not only at the next tick.
            dispatch(&app);
        });
    }
}

/// Ends a turn, whatever happens.
struct Turn {
    app: Arc<App>,
    ran: bool,
}
impl Drop for Turn {
    fn drop(&mut self) {
        let q = &self.app.refreshes;
        q.done(self.ran, q.overloaded());
    }
}

enum Next {
    Done,
    Retry,
    LetExpire,
}

async fn refresh(app: &Arc<App>, e: &Arc<Entry>, ran: &mut bool) -> Next {
    let no = |why: &'static str| app.reg.stripes.trace.add(e.key, || Event::NoRefresh { key: e.key, why });
    if crate::limit::at(Stage::Only) {
        no("memory");
        return Next::LetExpire;
    }
    let spec = &e.spec;
    let policy = app.policy.load_full();
    let Ok(grant) = policy.decide(&spec.ctx.user, &spec.reads, &spec.digest, spec.hints) else {
        return Next::LetExpire;
    };
    // After losing privileges, the user has to ask the server: our account may see more.
    if grant.prefetch == Some(false) || e.flushed(&policy) || app.changes.allowed(&spec.ctx.user, e.s.pos).is_err() {
        return Next::LetExpire;
    }
    // Units are short: leave them to queries that someone waits for.
    let tenant = &spec.ctx.tenant;
    if app.limit.exhausted() || tenant.limit.exhausted() || app.db.exhausted() || tenant.db.exhausted() {
        no("limits");
        return Next::LetExpire;
    }
    let local = app.local();
    let Join::Leader(flight) = local.flights.join(e.key, app.cfg.cache.max_same_query) else {
        return Next::LetExpire;
    };
    let good = |s: &Stored| {
        s.created > e.s.created && app.changes.check(s, &spec.ctx.user, spec.tables(), &spec.mins, e.pin()).is_ok()
    };
    let lease = match app.acquire(e.key, &spec.digest, good, grant.ttl_ms, None).await {
        Acquired::Hit(s) => {
            inc(&app.reg.t().refresh_shared);
            let new = Entry::new(e.key, &s, spec.clone(), &e.cmd());
            insert(app, new.clone(), grant.prefetch);
            flight.finish(Outcome::Done(new));
            return Next::Done;
        }
        Acquired::Busy => return Next::Retry,
        Acquired::Run(l) => l,
    };
    let _slot = match app.slots_of(&spec.digest).map(|s| s.turn_if_free()) {
        Some(None) => {
            no("limits");
            return Next::Retry;
        }
        s => s,
    };
    let mut held = vec![];
    for l in [&tenant.db, &app.db].into_iter().filter(|l| l.on()) {
        let Some(h) = l.enter_if_free().await else {
            no("limits");
            return Next::Retry;
        };
        held.push(h);
    }
    let (created, seq) = (now_ms(), app.changes.position(0, 0));
    let cmd = e.cmd();
    let x = match execute(app, spec, &cmd, e.s.runtime_us).await {
        Ok(Some(x)) => x,
        Ok(None) => {
            inc(&app.reg.t().refresh_no_connection);
            no("no connection");
            return Next::Retry;
        }
        Err(err) => {
            inc(&app.reg.t().refresh_failed);
            no("failed");
            tracing::debug!("refresh of {}: {err:#}", spec.digest.id_text);
            return Next::LetExpire;
        }
    };
    *ran = true;
    let best = app.refreshes.compare(&x, e);
    held.into_iter().for_each(|h| h.done(x.us));
    // From a replica: older by its lag.
    let created = created.saturating_sub(x.behind_ms);
    let pos = if x.behind_ms > 0 { app.changes.position(created, x.behind_ms) } else { seq };
    let useful = created > e.s.created && created + grant.ttl_ms > now_ms();
    let Some(stored) = storable(&x, (created, pos), grant.ttl_ms, e.s.client_run).filter(|_| useful) else {
        inc(&app.reg.t().refresh_failed);
        return Next::LetExpire;
    };
    app.keep_told(e.key, &stored, x.told.clone());
    let new = Entry::refreshed(e.key, &stored, spec.clone(), &cmd, best);
    let (t, c, same) = (app.reg.t(), &spec.digest.c, (stored.wire[..] == e.plain()[..]) as u64);
    app.reg.backend(&spec.digest, x.us, x.bytes, false);
    inc(&t.refresh);
    inc(&c.refresh);
    add(&t.refresh_us, x.us);
    add(&c.refresh_us, x.us);
    app.charge(&spec.ctx.tenant, 0, Work::Fill.cost(x.bytes));
    add(&spec.ctx.tenant.u().backend_us, x.us);
    add(&spec.ctx.tenant.u().refresh_us, x.us);
    add(&t.refresh_same, same);
    add(&c.refresh_same, same);
    if let Some(l) = lease {
        l.store(stored, spec.clone());
    }
    insert(app, new.clone(), grant.prefetch);
    flight.finish(Outcome::Done(new));
    Next::Done
}

/// A response that may be given to others: one complete result set, which left the session as it was,
/// without warnings or with known ones.
/// `from`: the time and the number of the changes that its data is from.
pub fn storable(x: &Exec, (created, pos): (u64, u64), ttl_ms: u64, client_run: u64) -> Option<Stored> {
    let wire = x.wire.clone()?;
    let changed = x.status.is_some_and(|s| s & status::SESSION_CHANGED != 0);
    (x.error.is_none()
        && x.result_sets == 1
        && (x.warnings == 0 || x.told.is_some())
        && !changed
        && x.status_at.len() < 256)
        .then(|| Stored {
            times: Times { created, expires: created + ttl_ms, pos, runtime_us: x.us, client_run },
            status_at: x.status_at.clone(),
            load: x.load,
            wire,
        })
}

/// Find a connection for the query: the prefetch account, an idle pooled connection of the same user, or an
/// idle client session of the same user in the same state. None = nothing free.
async fn execute(app: &Arc<App>, spec: &Arc<Spec>, cmd: &Cmd, last_us: u64) -> Result<Option<Exec>> {
    let max = app.cfg.cache.max_result.0 as usize;
    let limit = app.db_timeout(&spec.ctx.tenant, Some(&spec.digest));
    if app.postgresql() {
        if let Some(x) = crate::pgsql::auth::refresh(app, spec, cmd, max, limit).await? {
            return Ok(Some(x));
        }
    } else if let (true, Cmd::Query(c)) = (app.mongodb(), cmd) {
        if let Some(x) = crate::mongo::auth::refresh(app, c, max, limit).await? {
            return Ok(Some(x));
        }
    } else if spec.ctx.replayable {
        if let Some(l) = app.cfg.prefetch.login() {
            let Some(server) = app.backend.servers.now().primary.clone() else { return Ok(None) };
            let (mut b, state) = match app.dedicated.take(&server, spec.ctx.caps, spec.ctx.id) {
                Some(c) => c,
                None => (log_in!(l, |u, p| app.backend.login(&server, u, p, spec.ctx.caps).await)?, 0),
            };
            if state != spec.ctx.id {
                if state != 0 {
                    reset(&mut b).await?;
                }
                replay(&mut b, spec).await?;
            }
            b.limit_time(limit).await?;
            let x = rerun(&mut b, spec, cmd, max, app.cfg.cache.with_warnings).await?;
            app.dedicated.put(spec.ctx.caps, b, spec.ctx.id);
            return Ok(Some(x));
        }
        let user = &spec.ctx.user;
        let current = |b: &BackConn| !app.changes.outdated(user, &b.joined);
        if let Some(mut b) = app.backend.take_for(user, spec.ctx.caps, current) {
            replay(&mut b, spec).await?;
            b.limit_time(limit).await?;
            let x = rerun(&mut b, spec, cmd, max, app.cfg.cache.with_warnings).await?;
            app.backend.give_back(b).await;
            return Ok(Some(x));
        }
    }
    if last_us > app.cfg.prefetch.borrow_max.0 * 1000 {
        return Ok(None);
    }
    // Longest idle first: the least likely to be needed in the next moment.
    let pick = app.sessions.get(&spec.ctx.id).and_then(|m| {
        let idle = |h: &Arc<crate::app::Handle>| Some(h.idle_since.load(Relaxed)).filter(|t| *t > 0);
        m.values().take(64).filter_map(|h| Some((idle(h)?, h.clone()))).min_by_key(|x| x.0).map(|x| x.1)
    });
    let Some(h) = pick else { return Ok(None) };
    let (reply, rx) = tokio::sync::oneshot::channel();
    if h.jobs.try_send(Msg::Refresh(Job { spec: spec.clone(), cmd: cmd.clone(), reply })).is_err() {
        return Ok(None);
    }
    Ok(rx.await.ok())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn schedule() {
        let s = Scheduler::default();
        for k in 0..5000 {
            s.look.lock().insert(((k / 10) << CREATED | 7, k));
            s.end.lock().insert((1000 << CREATED, k));
        }
        s.clean(|i| i.1 % 5 == 0);
        assert_eq!(s.len(), 2000);
        let mut all = due(&s.look, 199 * TICK_MS);
        assert_eq!(all.len(), BATCH);
        all.extend(due(&s.look, 199 * TICK_MS));
        assert_eq!((all.len(), s.len()), (400, 1600));
        assert!(all.is_sorted() && all.iter().all(|i| i.0 >> CREATED <= 199));
        assert!(due(&s.look, 199 * TICK_MS).is_empty() && due(&s.end, 999 * TICK_MS).is_empty());
    }

    /// Prints what the schedule takes for each result.
    #[test]
    #[ignore]
    fn measure() {
        let (s, before) = (Scheduler::default(), crate::memory::allocated().unwrap());
        let each = |s: &Scheduler| (crate::memory::allocated().unwrap() - before) as f64 / s.len() as f64;
        for k in 0..200_000 {
            s.look.lock().insert(((k / 30) << CREATED, k.wrapping_mul(0x9e37_79b9_7f4a_7c15)));
        }
        println!("{} bytes each", each(&s));
        s.clean(|i| i.1 % 5 != 0);
        println!("{} after cleaning", each(&s));
    }

    #[test]
    fn queue() {
        let q = Queue::new(&crate::config::Prefetch { concurrency: 16, ..Default::default() });
        let due = |value, key| Due { value, since: Instant::now(), created: 0, key };
        for k in 0..40u128 {
            q.push(due((k * 7 % 40) as f64, k));
            q.push(due(100.0, k)); // already waiting
        }
        let first: Vec<f64> = std::iter::from_fn(|| q.take()).map(|d| d.value).collect();
        assert_eq!((first, q.state()), (vec![39.0, 38.0, 37.0, 36.0], (4, 4, 36)));
        // As fast as usual: more, up to the maximum. Not for turns without a query.
        (0..4).for_each(|_| q.done(false, false));
        assert_eq!(q.state().1, 4);
        let round = |slow| {
            let n = std::iter::from_fn(|| q.take()).count();
            (0..n).for_each(|_| q.done(true, slow));
            (0..40).for_each(|k| q.push(due(1.0, 100 + k)));
            q.state().1
        };
        // About one more per round.
        assert_eq!([round(false), round(false), round(false)], [4, 5, 6]);
        assert_eq!((0..20).fold(0, |_, _| round(false)), 16);
        // Too slow: less, one step per round, but always a few.
        assert_eq!([round(true), round(true), round(true), round(true)], [11, 7, 4, 4]);
        assert_eq!([round(false), round(false)], [4, 5]);
    }
}
