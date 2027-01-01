//! The memory of a cache node: results, and who is producing which one at the moment. Nothing is written to disk.

use super::wire::{Answer, NodeStats};
use crate::cache::allocated;
use crate::cache::room::{self, Keyed, Room, mix};
use crate::stats::now_ms;
use bytes::Bytes;
use dashmap::DashMap;
use parking_lot::Mutex;
use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use tokio::sync::oneshot;

type Key = u128;

/// Entries in a piece of the list by expiry.
const PIECE: usize = 1 << 12;
type Piece = Vec<(u64, u64)>;

/// A user in a server group, and the bytes of the results.
pub struct Owner {
    pub group: String,
    pub user: String,
    bytes: AtomicU64,
}

pub struct Item {
    pub key: Key,
    pub version: u64,
    pub created: u64,
    pub expires: u64,
    pub data: Bytes,
    pub owner: Arc<Owner>,
}
impl Keyed for Item {
    fn key(&self) -> Key {
        self.key
    }
    fn data(&self) -> &[u8] {
        &self.data
    }
    fn move_data(&mut self) {
        self.data = Bytes::copy_from_slice(&self.data);
    }
}
impl Item {
    /// Time of the database that it saves, for the memory that it takes.
    pub fn worth(&self) -> u64 {
        super::wire::run_us(&self.data).unwrap_or(0).saturating_mul(1 << 10) / self.weight()
    }
    /// Measured: the entry, its places in the cache and the index by expiry take about 200 bytes besides the result.
    fn weight(&self) -> u64 {
        allocated(self.data.len()) as u64 + 200
    }
}
impl Drop for Item {
    fn drop(&mut self) {
        self.owner.bytes.fetch_sub(self.weight(), Relaxed);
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
    map: Room<Item>,
    /// Valid results that had to make room.
    evicted: AtomicU64,
    flights: DashMap<Key, Flight>,
    /// What to remove, by the second in which it expires: the hash of the key, and the version. In pieces, as a list of
    /// millions takes long to grow, and everybody who stores a result waits.
    due: Mutex<BTreeMap<u64, Vec<Piece>>>,
    owners: DashMap<String, HashMap<String, Arc<Owner>>>,
    version: AtomicU64,
    size: u64,
    /// No results of nodes that were there at this time are here, ms since epoch.
    pub settled: AtomicU64,
    pub meters: Meters,
}

/// For the metrics of a node.
#[derive(Default)]
pub struct Meters {
    /// Connections of proxies and other nodes.
    pub connected: AtomicU64,
    pub handed_over: AtomicU64,
    /// Results that have another place now and are not there yet.
    pub to_hand_over: AtomicU64,
    /// 1 = FoundationDB has answered the last time.
    pub state_answers: AtomicU64,
    pub leaving: AtomicU64,
}

impl Store {
    pub fn new(size: u64, max_result: u64) -> Self {
        // With few results in each part, some parts throw out results while others have room. A node that takes over those
        // of another one is nearly full, so small nodes have fewer parts. Each request comes through the network, and
        // compared with that, waiting for a lock is nothing.
        let parts = room::parts(size, 8 * max_result, 8);
        Store {
            map: Room::new(size, parts),
            evicted: AtomicU64::new(0),
            flights: DashMap::new(),
            due: Default::default(),
            owners: DashMap::new(),
            // After a restart no version comes back with another result.
            version: AtomicU64::new(now_ms() << 20),
            size,
            settled: AtomicU64::new(0),
            meters: Default::default(),
        }
    }

    pub fn capacity(&self) -> u64 {
        self.size
    }
    pub fn weight(&self) -> u64 {
        self.map.weight()
    }
    /// Use only this part of the memory for results.
    pub fn set_part(&self, part: f64) {
        let size = (self.size as f64 * part) as u64;
        let parts = self.map.parts() as u64;
        if self.map.capacity() / parts != size / parts {
            let now = now_ms();
            let gone = self.map.set_capacity(size);
            self.evicted.fetch_add(gone.iter().filter(|i| i.expires > now).count() as u64, Relaxed);
        }
    }

    pub fn compact(&self, sparse: impl Fn(&[*const u8]) -> Vec<bool>) -> usize {
        self.map.compact(sparse)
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
        let item = Item { key, version, created, expires, data, owner };
        item.owner.bytes.fetch_add(item.weight(), Relaxed);
        let (size, item, now) = (item.weight(), Arc::new(item), now_ms());
        // What it took to produce it. Nothing else looks into the data.
        let cost = super::wire::run_us(&item.data).unwrap_or(0);
        let old = self.map.peek(&key).filter(|o| o.created > created && o.expires > now);
        let (answer, result) = match old {
            Some(o) => (Answer::Newer, Some(o)),
            None if size > self.map.largest() => (Answer::TooLarge, None),
            None if expires <= now => (Answer::Stored { size: 0 }, None),
            None => {
                let gone = self.map.insert(item.clone(), size, cost);
                self.evicted.fetch_add(gone.evicted.iter().filter(|i| i.expires > now).count() as u64, Relaxed);
                self.expect(expires / 1000 + 1, (mix(key), version));
                (Answer::Stored { size }, Some(item))
            }
        };
        // Only now: who comes in between finds the result.
        self.finish(key, None, result);
        answer
    }

    fn expect(&self, second: u64, x: (u64, u64)) {
        let mut due = self.due.lock();
        let pieces = due.entry(second).or_default();
        match pieces.last_mut().filter(|p| p.len() < PIECE) {
            Some(p) => p.push(x),
            None => pieces.push(vec![x]),
        }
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
    pub fn since(&self, version: u64) -> Vec<Arc<Item>> {
        let now = now_ms();
        let mut all = self.map.all();
        all.retain(|i| i.version > version && i.expires > now);
        all
    }

    /// Remove what has expired. Called about once per second.
    pub fn sweep(&self) {
        let now = now_ms() / 1000;
        let next = || {
            let mut due = self.due.lock();
            let first = due.first_entry().filter(|e| *e.key() <= now)?;
            Some(first.remove())
        };
        for mut piece in std::iter::from_fn(next).flatten() {
            self.map.remove_all(&mut piece, |i, v| i.version == *v);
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
            evicted: self.evicted.load(Relaxed),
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

    #[test]
    fn what_is_worth_most_for_its_size() {
        let result = |runtime_us, len: usize| {
            let times = crate::cache::Times { created: 1, expires: 9, pos: 0, runtime_us, client_run: 0 };
            let s = crate::cache::Stored {
                times,
                status_at: vec![],
                load: 0.0,
                wire: (0..len).map(|i| ((i * i * 31) >> 3) as u8).collect::<Vec<_>>().into(),
            };
            super::super::wire::encode(&s, "u", &Default::default()).unwrap()
        };
        let s = Store::new(1 << 20, 10 << 10);
        for (key, us, len) in [(1, 1_000, 100), (2, 50_000, 100), (3, 50_000, 9_000), (4, 10, 9_000)] {
            s.put(key, "g", "u", 1, now_ms() + 60_000, result(us, len));
        }
        let mut all = s.since(0);
        all.sort_by_cached_key(|i| std::cmp::Reverse(i.worth()));
        assert_eq!(all.iter().map(|i| i.key).collect::<Vec<_>>(), [2, 3, 1, 4]);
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

    /// Prints what a result really takes. By hand: other tests use memory at the same time.
    #[test]
    #[ignore]
    fn measure() {
        let (s, before) = (Store::new(1 << 30, 1 << 20), crate::memory::allocated().unwrap());
        (0..200_000u64).for_each(|i| {
            s.put(mix(i as Key) as Key, "g", "u", 1, now_ms() + 60_000 + i, Bytes::copy_from_slice(&[1; 112]));
        });
        let each = |n: u64| n as f64 / 200_000.0;
        println!("{} bytes each, counted {}", each(crate::memory::allocated().unwrap() - before), each(s.weight()));
        (0..200_000u64).for_each(|i| assert!(matches!(s.get(mix(i as Key) as Key, 0, None), Got::Hit(_))));
        println!("after use: {}", each(crate::memory::allocated().unwrap() - before));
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
        put(&s, 2, 1, 200, 100);
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        s.sweep();
        assert_eq!(s.stats("g").entries, 1);
        put(&s, 1, 3, 200, 100);
        std::thread::sleep(std::time::Duration::from_millis(2_100));
        s.sweep();
        assert!(s.stats("g").users.is_empty() && s.stats("g").bytes == 0);
    }
}
