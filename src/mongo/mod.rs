//! MongoDB. See docs/design-mongodb.md.

pub mod auth;
pub mod bson;
pub mod changes;
pub mod cursors;
pub mod exchange;
pub mod login;
pub mod mirror;
pub mod session;
pub mod shape;
pub mod topology;
pub mod wire;

use crate::stats::now_ms;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

/// What the connections of a server group have in common. Drivers take any connection of their pool for the next
/// command, so what belongs to a session of a client can't be kept with the connection.
#[derive(Default)]
pub struct State {
    pub cursors: cursors::Cursors,
    pub writes: Writes,
    /// Connections of the prefetch account.
    own: Mutex<Vec<auth::Own>>,
}

/// When clients last wrote, and what transactions have written so far.
#[derive(Default)]
pub struct Writes {
    last: DashMap<(u64, u64), u64>,
    /// For everybody: after the list had to be emptied.
    all: AtomicU64,
    open: DashMap<u64, (u64, Vec<Option<String>>)>,
}

/// Each takes about 40 bytes.
const MAX_WRITES: usize = 200_000;
const MAX_OPEN: usize = 20_000;
/// Instead of a collection: it is not known which; any.
const UNKNOWN: u64 = 0;
const ANY: u64 = 1;

fn number(s: &str) -> u64 {
    xxhash_rust::xxh3::xxh3_64(s.as_bytes()).max(2)
}

impl Writes {
    /// `who`: by what the client can be recognized later.
    pub fn wrote(&self, who: &[u64], coll: Option<&str>) {
        let now = now_ms();
        if self.last.len() > MAX_WRITES {
            // First the time, so that nobody finds neither.
            self.all.fetch_max(now, Relaxed);
            self.last.clear();
        }
        for w in who {
            self.last.insert((*w, coll.map_or(UNKNOWN, number)), now);
            self.last.insert((*w, ANY), now);
        }
    }
    /// Results for this client must be newer.
    pub fn floor(&self, who: &[u64], colls: &[String], unknown: bool) -> u64 {
        let all = self.all.load(Relaxed);
        if self.last.is_empty() {
            return all;
        }
        let get = |w: u64, c: u64| self.last.get(&(w, c)).map_or(0, |t| *t);
        who.iter().fold(all, |t, w| {
            if unknown {
                return t.max(get(*w, ANY));
            }
            colls.iter().fold(t.max(get(*w, UNKNOWN)), |t, c| t.max(get(*w, number(c))))
        })
    }

    pub fn begin(&self, session: u64) {
        self.open.remove(&session);
    }
    /// Written in a transaction, which others see when it ends.
    pub fn later(&self, session: u64, colls: &[Option<String>]) {
        if self.open.len() > MAX_OPEN {
            // Those that have ended are kept, as a commit can be repeated.
            let old = now_ms().saturating_sub(600_000);
            self.open.retain(|_, x| x.0 > old);
        }
        let mut x = self.open.entry(session).or_default();
        x.0 = now_ms();
        for c in colls {
            if !x.1.contains(c) {
                x.1.push(c.clone());
            }
        }
    }
    /// What a transaction has written.
    pub fn of(&self, session: u64) -> Vec<Option<String>> {
        self.open.get(&session).map_or(vec![], |x| x.1.clone())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn own_writes() {
        let w = Writes::default();
        let c = |s: &str| [s.to_string()];
        assert_eq!(w.floor(&[1, 2], &c("a.b"), true), 0);
        w.wrote(&[1], Some("a.b"));
        assert!(w.floor(&[1, 2], &c("a.b"), false) > 0 && w.floor(&[1], &c("a.c"), true) > 0);
        assert_eq!((w.floor(&[1], &c("a.c"), false), w.floor(&[2], &c("a.b"), true)), (0, 0));
        w.wrote(&[2], None);
        assert!(w.floor(&[2], &c("a.c"), false) > 0);
        w.later(5, &[Some("a.b".into()), None]);
        w.later(5, &[None]);
        assert_eq!(w.of(5), [Some("a.b".into()), None]);
        w.begin(5);
        assert!(w.of(5).is_empty());
    }
}
