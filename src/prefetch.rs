//! Refreshes popular results shortly before they expire, so nobody has to wait for them.

use crate::app::{Acquired, App, Job, Msg};
use crate::cache::{Entry, Join, Key, Outcome, Spec, Stored};
use crate::config::Compress;
use crate::limiter::Work;
use crate::mysql::backend::{BackConn, Exec, replay, rerun, reset};
use crate::mysql::wire::status;
use crate::stats::{add, inc, now_ms};
use crate::trace::Event;
use anyhow::Result;
use parking_lot::Mutex;
use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::Ordering::Relaxed;
use std::time::Duration;

/// Time-ordered list of results to look at: at their refresh time or at expiry.
#[derive(Default)]
pub struct Scheduler(Mutex<BTreeSet<Item>>);

/// (tick, when the result was created, key)
type Item = (u64, u64, Key);

const TICK_MS: u64 = 5;

impl Scheduler {
    fn at(&self, when: u64, e: &Entry) {
        self.0.lock().insert((when / TICK_MS + 1, e.s.created, e.key));
    }
    fn due(&self, now: u64) -> BTreeSet<Item> {
        let mut m = self.0.lock();
        let later = m.split_off(&(now / TICK_MS + 1, 0, 0));
        std::mem::replace(&mut *m, later)
    }
    pub fn len(&self) -> usize {
        self.0.lock().len()
    }
    /// Forget results that were evicted. Without this, those with a long TTL would pile up here.
    fn clean(&self, keep: impl Fn(&Item) -> bool) {
        // Not under the lock, which every new result needs.
        let old = std::mem::take(&mut *self.0.lock());
        let old: Vec<Item> = old.into_iter().filter(keep).collect();
        for part in old.chunks(1000) {
            self.0.lock().extend(part);
        }
    }
}

/// How long before expiry the refresh starts: enough for a few runs of the query, at most half the TTL.
fn lead(s: &Stored) -> u64 {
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
    e.wanted.store(want, Relaxed);
    app.sched.at(at, &e);
    crate::trace::stored(&e, e.is_refresh());
    app.local().insert(&crate::pack::for_local(app, &e));
}

/// Shortly before the end of the minimum TTL.
fn min_end(app: &App, e: &Entry) -> Option<u64> {
    let min = e.spec.mins.least;
    (app.changes.on && min > 0).then(|| {
        // Not earlier than necessary: this decides how often the query runs.
        let lead = (min / 10).max(3 * e.s.runtime_us / 2000 + 20).min(min / 2);
        e.s.created + min - lead
    })
}

pub async fn run(app: Arc<App>) {
    let mut tick = tokio::time::interval(Duration::from_millis(TICK_MS));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tick.tick().await;
        let now = now_ms();
        if app.cfg.cache.compress == Compress::Auto {
            app.local().measure(app.cfg.cache.compress_when_full);
        }
        if app.sched.len() > 2 * app.reg.stripes.totals().local_entries as usize + 1000 {
            app.sched.clean(|(_, created, key)| app.local().peek(key).is_some_and(|e| e.s.created == *created));
        }
        for (_, created, key) in app.sched.due(now) {
            // Not found: evicted, so not popular enough. Different: already replaced by a newer result.
            let Some(e) = app.local().peek(&key).filter(|e| e.s.created == created) else { continue };
            if e.s.expires <= now {
                app.local().remove(&key, created);
                let t = app.reg.t();
                inc(&t.expired);
                // It was popular, and the next client has to wait.
                if e.wanted.load(Relaxed) && e.hits.load(Relaxed) >= app.cfg.prefetch.min_hits {
                    inc(&t.refresh_missed);
                    inc(&e.spec.digest.c.refresh_missed);
                    add(&t.refresh_missed_us, e.s.runtime_us);
                    add(&e.spec.digest.c.refresh_missed_us, e.s.runtime_us);
                }
            } else if now + TICK_MS < e.s.expires - lead(&e.s) && !app.changes.any(&e.s, &e.spec.tables, &e.spec.mins) {
                // Looked at for its minimum TTL, but nothing has changed.
                app.sched.at(e.s.expires - lead(&e.s), &e);
            } else if app.cfg.prefetch.enabled
                && e.hits.load(Relaxed) >= app.cfg.prefetch.min_hits
                && now.saturating_sub(e.s.client_run) < app.cfg.prefetch.max_age.0
            {
                match app.refresh_slots.clone().try_acquire_owned() {
                    Ok(slot) => {
                        let app = app.clone();
                        tokio::spawn(async move {
                            let next = refresh(&app, &e).await;
                            drop(slot);
                            if let Next::Retry = next {
                                let pause = (lead(&e.s) / 8).max(TICK_MS);
                                app.sched.at((now_ms() + pause).min(e.s.expires), &e);
                            } else if let Next::LetExpire = next {
                                app.sched.at(e.s.expires, &e);
                            }
                        });
                    }
                    Err(_) => app.sched.at((now + TICK_MS).min(e.s.expires), &e),
                }
            } else {
                app.sched.at(e.s.expires, &e);
            }
        }
    }
}

enum Next {
    Done,
    Retry,
    LetExpire,
}

async fn refresh(app: &Arc<App>, e: &Arc<Entry>) -> Next {
    let no = |why: &'static str| app.reg.stripes.trace.add(e.key, || Event::NoRefresh { key: e.key, why });
    let spec = &e.spec;
    let policy = app.policy.load_full();
    let Ok(grant) = policy.decide(&spec.ctx.user, &spec.reads, &spec.digest, spec.directive) else {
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
    let good =
        |s: &Stored| s.created > e.s.created && app.changes.check(s, &spec.ctx.user, &spec.tables, &spec.mins).is_ok();
    let lease = match app.acquire(e.key, &spec.digest, good, grant.ttl_ms, None).await {
        Acquired::Hit(s) => {
            inc(&app.reg.t().refresh_shared);
            let new = Entry::new(e.key, s, spec.clone());
            insert(app, new.clone(), grant.prefetch);
            flight.finish(Outcome::Done(new));
            return Next::Done;
        }
        Acquired::Busy => return Next::Retry,
        Acquired::Run(l) => l,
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
    let x = match execute(app, spec, e.s.runtime_us).await {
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
    held.into_iter().for_each(|h| h.done(x.us));
    // From a replica: older by its lag.
    let created = created.saturating_sub(x.behind_ms);
    let pos = if x.behind_ms > 0 { app.changes.position(created, x.behind_ms) } else { seq };
    let useful = created > e.s.created && created + grant.ttl_ms > now_ms();
    let Some(stored) = storable(&x, (created, pos), grant.ttl_ms, e.s.client_run).filter(|_| useful) else {
        inc(&app.reg.t().refresh_failed);
        return Next::LetExpire;
    };
    let new = Entry::refreshed(e.key, stored, spec.clone());
    let (t, c, same) = (app.reg.t(), &spec.digest.c, (new.s.wire == e.plain()) as u64);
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
        l.store(new.s.clone(), spec.clone());
    }
    insert(app, new.clone(), grant.prefetch);
    flight.finish(Outcome::Done(new));
    Next::Done
}

/// A response that may be given to others: one complete result set without warnings, which left the session as it was.
/// `from`: the time and the number of the changes that its data is from.
pub fn storable(x: &Exec, (created, pos): (u64, u64), ttl_ms: u64, client_run: u64) -> Option<Stored> {
    let wire = x.wire.clone()?;
    let changed = x.status.is_some_and(|s| s & status::SESSION_CHANGED != 0);
    (x.error.is_none() && x.result_sets == 1 && x.warnings == 0 && !changed).then(|| Stored {
        created,
        expires: created + ttl_ms,
        pos,
        runtime_us: x.us,
        client_run,
        status_at: x.status_at.clone(),
        wire,
    })
}

/// Find a connection for the query: the prefetch account, an idle pooled connection of the same user, or an
/// idle client session of the same user in the same state. None = nothing free.
async fn execute(app: &Arc<App>, spec: &Arc<Spec>, last_us: u64) -> Result<Option<Exec>> {
    let max = app.cfg.cache.max_result.0 as usize;
    let limit = app.db_timeout(&spec.ctx.tenant);
    if app.postgresql() {
        if let Some(x) = crate::pgsql::auth::refresh(app, spec, max, limit).await? {
            return Ok(Some(x));
        }
    } else if spec.ctx.replayable {
        if let (Some(u), Some(p)) = (&app.cfg.prefetch.user, &app.cfg.prefetch.password) {
            let Some(server) = app.backend.servers.now().primary.clone() else { return Ok(None) };
            let (mut b, state) = match app.dedicated.take(&server, spec.ctx.caps, spec.ctx.id) {
                Some(c) => c,
                None => (app.backend.login(&server, u, p, spec.ctx.caps).await?, 0),
            };
            if state != spec.ctx.id {
                if state != 0 {
                    reset(&mut b).await?;
                }
                replay(&mut b, spec).await?;
            }
            b.limit_time(limit).await?;
            let x = rerun(&mut b, spec, max).await?;
            app.dedicated.put(spec.ctx.caps, b, spec.ctx.id);
            return Ok(Some(x));
        }
        let user = &spec.ctx.user;
        let current = |b: &BackConn| !app.changes.outdated(user, &b.joined);
        if let Some(mut b) = app.backend.take_for(user, spec.ctx.caps, current) {
            replay(&mut b, spec).await?;
            b.limit_time(limit).await?;
            let x = rerun(&mut b, spec, max).await?;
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
    if h.jobs.try_send(Msg::Refresh(Job { spec: spec.clone(), reply })).is_err() {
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
        for k in 0..5000u128 {
            s.0.lock().insert((k as u64 / 10, 7, k));
        }
        s.clean(|i| i.2 % 5 == 0);
        assert_eq!(s.len(), 1000);
        let due = s.due(99 * TICK_MS);
        assert_eq!((due.len(), s.len()), (200, 800));
        assert!(due.iter().all(|i| i.0 <= 99));
    }
}
