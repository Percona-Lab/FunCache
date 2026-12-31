//! The memory of a cache node: results, and who is producing which one at the moment. Nothing is written to disk.

use super::wire::{Answer, NodeStats};
use crate::stats::now_ms;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use quick_cache::OptionsBuilder;
use quick_cache::sync::Cache;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::Relaxed};
use tokio::sync::oneshot;

type Key = u128;

/// A user in a server group, and the bytes of the results.
pub struct Owner {
    pub group: String,
    pub user: String,
    bytes: AtomicU64,
}

pub struct Item {
    pub version: u64,
    pub created: u64,
    pub expires: u64,
    pub data: Bytes,
    pub owner: Arc<Owner>,
    /// By a newer result, so it does not end for lack of room.
    replaced: AtomicBool,
}
impl Item {
    /// The entry, the index by expiry and the allocator take about 200 bytes besides the result.
    fn weight(&self) -> u64 {
        self.data.len() as u64 + 200
    }
}
impl Drop for Item {
    fn drop(&mut self) {
        self.owner.bytes.fetch_sub(self.weight(), Relaxed);
    }
}

#[derive(Clone)]
struct Weigh;
impl quick_cache::Weighter<Key, Arc<Item>> for Weigh {
    fn weight(&self, _: &Key, i: &Arc<Item>) -> u64 {
        i.weight()
    }
}

/// Counts valid results that had to make room. A result that a newer one replaces ends here too, and does not count.
#[derive(Clone, Default)]
struct Evicted {
    n: Arc<AtomicU64>,
}
impl quick_cache::Lifecycle<Key, Arc<Item>> for Evicted {
    /// Freed after the lock is released.
    type RequestState = Vec<(Key, Arc<Item>)>;
    fn begin_request(&self) -> Self::RequestState {
        vec![]
    }
    fn on_evict(&self, s: &mut Self::RequestState, k: Key, i: Arc<Item>) {
        s.push((k, i));
    }
    fn end_request(&self, s: Self::RequestState) {
        let now = now_ms();
        self.n
            .fetch_add(s.iter().filter(|(_, i)| i.expires > now && !i.replaced.load(Relaxed)).count() as u64, Relaxed);
    }
}

/// Somebody is producing a result.
struct Flight {
    /// The connection with the right to do so. The right ends with it.
    by: u64,
    waiting: Vec<oneshot::Sender<Woken>>,
}

/// Why waiting is over.
pub enum Woken {
    Result(Arc<Item>),
    /// No result came. The one who gets this can try to become the producer.
    Again,
}

pub enum Got {
    Hit(Arc<Item>),
    Lease,
    Missing,
    /// Another connection produces it.
    Wait(oneshot::Receiver<Woken>),
}

pub struct Store {
    map: Cache<Key, Arc<Item>, Weigh, quick_cache::DefaultHashBuilder, Evicted>,
    evicted: Evicted,
    flights: DashMap<Key, Flight>,
    /// What to remove, by the second in which it expires.
    due: Mutex<BTreeMap<u64, Vec<(Key, u64)>>>,
    owners: DashMap<String, HashMap<String, Arc<Owner>>>,
    version: AtomicU64,
    size: u64,
    /// No results of nodes that were there at this time are here, ms since epoch.
    pub settled: AtomicU64,
}

impl Store {
    pub fn new(size: u64, max_result: u64) -> Self {
        let cpus = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
        // Each part has a lock of its own, and must have room for several of the largest results.
        let parts = (size / (4 * max_result)).clamp(1, 8 * cpus).ilog2();
        let opt = OptionsBuilder::new()
            .estimated_items_capacity((size / 2000).clamp(1000, 50_000_000) as usize)
            .weight_capacity(size)
            .shards(1 << parts)
            .build()
            .expect("all required options are set");
        let evicted = Evicted::default();
        Store {
            map: Cache::with_options(opt, Weigh, Default::default(), evicted.clone()),
            evicted,
            flights: DashMap::new(),
            due: Default::default(),
            owners: DashMap::new(),
            // After a restart no version comes back with another result.
            version: AtomicU64::new(now_ms() << 20),
            size,
            settled: AtomicU64::new(0),
        }
    }

    fn valid(&self, key: Key, not: u64) -> Option<Arc<Item>> {
        self.map.get(&key).filter(|i| i.version != not && i.expires > now_ms())
    }

    /// `by`: the connection, if it wants the right to produce the result.
    pub fn get(&self, key: Key, not: u64, by: Option<u64>) -> Got {
        if let Some(i) = self.valid(key, not) {
            return Got::Hit(i);
        }
        let Some(by) = by else { return Got::Missing };
        match self.flights.entry(key) {
            dashmap::Entry::Occupied(mut f) => {
                let (tx, rx) = oneshot::channel();
                let f = f.get_mut();
                // Those that gave up.
                f.waiting.retain(|w| !w.is_closed());
                f.waiting.push(tx);
                Got::Wait(rx)
            }
            dashmap::Entry::Vacant(v) => {
                // It may have come between the first look and the lock on this entry.
                if let Some(i) = self.valid(key, not) {
                    return Got::Hit(i);
                }
                v.insert(Flight { by, waiting: vec![] });
                Got::Lease
            }
        }
    }

    pub fn put(&self, key: Key, group: &str, user: &str, created: u64, expires: u64, data: Bytes) -> Answer {
        let owner = self.owner(group, user);
        let version = self.version.fetch_add(1, Relaxed) + 1;
        let item = Item { version, created, expires, data, owner, replaced: AtomicBool::new(false) };
        item.owner.bytes.fetch_add(item.weight(), Relaxed);
        let (size, item, now) = (item.weight(), Arc::new(item), now_ms());
        let there = self.map.peek(&key);
        let old = there.clone().filter(|o| o.created > created && o.expires > now);
        let (answer, result) = match old {
            Some(o) => (Answer::Newer, Some(o)),
            None if size > self.map.shard_capacity() => (Answer::TooLarge, None),
            None if expires <= now => (Answer::Stored { size: 0 }, None),
            None => {
                if let Some(o) = there {
                    o.replaced.store(true, Relaxed);
                }
                self.map.insert(key, item.clone());
                self.due.lock().entry(expires / 1000 + 1).or_default().push((key, version));
                (Answer::Stored { size }, Some(item))
            }
        };
        // Only now: who comes in between finds the result.
        self.finish(key, None, result);
        answer
    }

    /// End a flight. `by`: only if this connection has it.
    fn finish(&self, key: Key, by: Option<u64>, result: Option<Arc<Item>>) {
        let Some((_, f)) = self.flights.remove_if(&key, |_, f| by.is_none_or(|b| b == f.by)) else { return };
        for w in f.waiting {
            let _ = w.send(result.clone().map_or(Woken::Again, Woken::Result));
        }
    }
    pub fn release(&self, key: Key, by: u64) {
        self.finish(key, Some(by), None);
    }
    /// A connection has ended: others may produce what it was going to.
    pub fn release_all(&self, by: u64) {
        let keys: Vec<Key> = self.flights.iter().filter(|f| f.by == by).map(|f| *f.key()).collect();
        keys.into_iter().for_each(|k| self.release(k, by));
    }

    fn owner(&self, group: &str, user: &str) -> Arc<Owner> {
        if let Some(o) = self.owners.get(group).and_then(|g| g.get(user).cloned()) {
            return o;
        }
        let new = || Arc::new(Owner { group: group.into(), user: user.into(), bytes: AtomicU64::new(0) });
        self.owners.entry(group.into()).or_default().entry(user.into()).or_insert_with(new).clone()
    }

    /// These have another place now.
    pub fn forget(&self, moved: &[(Key, u64)]) {
        for (k, v) in moved {
            self.map.remove_if(k, |i| i.version == *v);
        }
    }

    /// Everything that is still valid and came after this version.
    pub fn since(&self, version: u64) -> Vec<(Key, Arc<Item>)> {
        let now = now_ms();
        self.map.iter().filter(|(_, i)| i.version > version && i.expires > now).collect()
    }

    /// Remove what has expired. Called about once per second.
    pub fn sweep(&self) {
        let now = now_ms() / 1000;
        let next = || {
            let mut due = self.due.lock();
            let first = due.first_entry().filter(|e| *e.key() <= now)?;
            Some(first.remove())
        };
        while let Some(keys) = next() {
            for (k, v) in keys {
                self.map.remove_if(&k, |i| i.version == v);
            }
        }
        // Users that have nothing any more. A result on its way holds a reference.
        self.owners.iter_mut().for_each(|mut g| g.retain(|_, o| o.bytes.load(Relaxed) > 0 || Arc::strong_count(o) > 1));
    }

    pub fn stats(&self, group: &str) -> NodeStats {
        NodeStats {
            max_bytes: self.size,
            settled: self.settled.load(Relaxed),
            bytes: self.map.weight(),
            entries: self.map.len() as u64,
            evicted: self.evicted.n.load(Relaxed),
            users: self
                .owners
                .get(group)
                .map_or(vec![], |g| g.iter().map(|(n, o)| (n.clone(), o.bytes.load(Relaxed))).collect()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn put(s: &Store, key: Key, created: u64, ttl: u64, len: usize) -> Answer {
        s.put(key, "g", "u", created, now_ms() + ttl, vec![1; len].into())
    }

    #[tokio::test]
    async fn one_produces_and_the_others_wait() {
        let s = Store::new(1 << 20, 1 << 10);
        assert!(matches!(s.get(1, 0, None), Got::Missing));
        assert!(matches!(s.get(1, 0, Some(10)), Got::Lease));
        let (Got::Wait(a), Got::Wait(b)) = (s.get(1, 0, Some(11)), s.get(1, 0, Some(12))) else { panic!() };
        // Not by one who does not have the right.
        s.release(1, 11);
        put(&s, 1, 5, 60_000, 100);
        for w in [a, b] {
            assert!(matches!(w.await, Ok(Woken::Result(i)) if i.data.len() == 100));
        }
        let Got::Hit(i) = s.get(1, 0, Some(11)) else { panic!() };
        // The caller knows that this one is outdated.
        assert!(matches!(s.get(1, i.version, Some(11)), Got::Lease));
        let Got::Wait(w) = s.get(1, i.version, Some(12)) else { panic!() };
        s.release_all(11);
        assert!(matches!(w.await, Ok(Woken::Again)));
        assert!(matches!(s.get(1, i.version, Some(12)), Got::Lease));
        assert!(matches!(put(&s, 1, 4, 60_000, 5), Answer::Newer));
        assert!(matches!(put(&s, 1, 6, 60_000, 5), Answer::Stored { .. }));
        assert!(s.flights.is_empty());
    }

    #[test]
    fn space_is_counted_and_comes_back() {
        let s = Store::new(1 << 20, 10 << 10);
        (0..500).for_each(|i| drop(put(&s, i, 1, 60_000, 5_000)));
        let t = s.stats("g");
        assert!(t.bytes <= 1 << 20 && t.bytes > 900_000 && t.evicted == 500 - t.entries, "{t:?}");
        assert_eq!(t.users, [("u".to_string(), t.bytes)]);
        assert!(matches!(put(&s, 1000, 1, 60_000, 2 << 20), Answer::TooLarge));
        // The same key again takes no more space.
        let (n, e) = (s.stats("g").entries, s.stats("g").evicted);
        (0..50).for_each(|i| drop(put(&s, 499, i + 2, 60_000, 5_000)));
        assert_eq!((s.stats("g").entries, s.stats("g").evicted), (n, e));
        let s = Store::new(1 << 20, 10 << 10);
        put(&s, 1, 1, 60_000, 100);
        put(&s, 2, 1, 1, 100);
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        s.sweep();
        assert_eq!(s.stats("g").entries, 1);
        put(&s, 1, 3, 1, 100);
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        s.sweep();
        assert!(s.stats("g").users.is_empty() && s.stats("g").bytes == 0);
    }
}
