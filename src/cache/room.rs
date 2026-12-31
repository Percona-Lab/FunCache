//! A map with limited memory that keeps what saves the most time.
//!
//! When it is full, the entry with the least value for its size leaves. The value is how often it was used, times what
//! it costs to get it again. Values age: they are counted from the level that those who left had when the entry was used
//! last, so that something expensive which nobody wants any more leaves, too. This is known as GreedyDual-Size with
//! frequency. The test below compares it with the usual order by use alone.

use super::Key;
use parking_lot::RwLock;
use std::collections::{BTreeSet, HashMap};
use std::hash::{BuildHasherDefault, Hasher};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

/// Keys are hashes already. Mixed all the same, as part of them chooses the shard.
#[derive(Default)]
pub struct Mix(u64);
impl Hasher for Mix {
    fn finish(&self) -> u64 {
        self.0
    }
    fn write(&mut self, _: &[u8]) {
        unreachable!("only for keys")
    }
    fn write_u128(&mut self, k: u128) {
        self.0 = mix(k);
    }
}
fn mix(k: Key) -> u64 {
    let x = (k as u64 ^ (k >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^ x >> 32
}

struct Slot<V> {
    v: Arc<V>,
    weight: u64,
    /// Microseconds per byte that every use saves.
    density: f32,
    uses: AtomicU32,
    /// The level at the last use.
    base: AtomicU64,
    /// Where it is in `order`. Its real place can be higher after further uses.
    place: u64,
}
impl<V> Slot<V> {
    fn worth(&self) -> u64 {
        // Not negative, so the bits have the same order as the numbers.
        let base = f64::from_bits(self.base.load(Relaxed));
        (base + self.uses.load(Relaxed) as f64 * self.density as f64).to_bits()
    }
}

struct Shard<V> {
    map: HashMap<Key, Slot<V>, BuildHasherDefault<Mix>>,
    order: BTreeSet<(u64, Key)>,
    weight: u64,
    capacity: u64,
    /// The value of the last one that had to leave.
    level: u64,
    /// How often those were used that have left lately, in two generations. When one comes again, it is no stranger.
    past: [HashMap<Key, u32, BuildHasherDefault<Mix>>; 2],
}
impl<V> Shard<V> {
    fn remember(&mut self, key: Key, uses: u32) {
        // As many as there are here, or a few more.
        if self.past[0].len() > self.map.len() / 2 + 16 {
            self.past.swap(0, 1);
            self.past[0] = Default::default();
        }
        self.past[0].insert(key, uses);
    }
    fn recall(&mut self, key: &Key) -> u32 {
        let [a, b] = &mut self.past;
        a.remove(key).or_else(|| b.remove(key)).unwrap_or(0)
    }
    fn take(&mut self, key: &Key) -> Option<Slot<V>> {
        let s = self.map.remove(key)?;
        self.order.remove(&(s.place, *key));
        self.weight -= s.weight;
        Some(s)
    }
    /// Make room for this much.
    fn shrink(&mut self, more: u64, out: &mut Vec<Arc<V>>) {
        while self.weight + more > self.capacity {
            let Some((place, key)) = self.order.pop_first() else { return };
            let Some(s) = self.map.get_mut(&key) else { continue };
            let now = s.worth();
            if now > place {
                s.place = now;
                self.order.insert((now, key));
                continue;
            }
            self.level = self.level.max(place);
            if let Some(s) = self.map.remove(&key) {
                self.weight -= s.weight;
                self.remember(key, s.uses.load(Relaxed));
                out.push(s.v);
            }
        }
    }
}

pub struct Room<V> {
    shards: Box<[RwLock<Shard<V>>]>,
}

/// What had to go for a new entry.
pub struct Gone<V> {
    pub replaced: Option<Arc<V>>,
    pub evicted: Vec<Arc<V>>,
}

impl<V> Room<V> {
    /// `parts`: a power of two. Each has its own lock, and its part of the memory.
    pub fn new(capacity: u64, parts: u32) -> Self {
        let n = parts.next_power_of_two();
        let shard = || Shard {
            map: Default::default(),
            order: BTreeSet::new(),
            weight: 0,
            capacity: capacity / n as u64,
            level: 0,
            past: Default::default(),
        };
        Room { shards: (0..n).map(|_| RwLock::new(shard())).collect() }
    }
    fn shard(&self, key: &Key) -> &RwLock<Shard<V>> {
        &self.shards[(mix(*key) >> 40) as usize & (self.shards.len() - 1)]
    }
    pub fn parts(&self) -> u32 {
        self.shards.len() as u32
    }
    pub fn capacity(&self) -> u64 {
        // All have the same.
        self.largest() * self.shards.len() as u64
    }
    /// Nothing larger can be kept.
    pub fn largest(&self) -> u64 {
        self.shards[0].read().capacity
    }
    pub fn weight(&self) -> u64 {
        self.shards.iter().map(|s| s.read().weight).sum()
    }
    pub fn len(&self) -> usize {
        self.shards.iter().map(|s| s.read().map.len()).sum()
    }
    /// Returns what does not fit any more.
    pub fn set_capacity(&self, capacity: u64) -> Vec<Arc<V>> {
        let mut out = vec![];
        for s in &self.shards {
            let mut s = s.write();
            s.capacity = capacity / self.shards.len() as u64;
            s.shrink(0, &mut out);
        }
        out
    }

    /// To use it.
    pub fn get(&self, key: &Key) -> Option<Arc<V>> {
        let shard = self.shard(key).read();
        let s = shard.map.get(key)?;
        s.uses.fetch_add(1, Relaxed);
        if s.base.load(Relaxed) != shard.level {
            s.base.store(shard.level, Relaxed);
        }
        Some(s.v.clone())
    }
    /// To look at it.
    pub fn peek(&self, key: &Key) -> Option<Arc<V>> {
        self.shard(key).read().map.get(key).map(|s| s.v.clone())
    }
    pub fn all(&self) -> Vec<(Key, Arc<V>)> {
        let mut out = vec![];
        for s in &self.shards {
            out.extend(s.read().map.iter().map(|(k, s)| (*k, s.v.clone())));
        }
        out
    }

    /// `cost`: microseconds to get it again. Something too large is evicted at once.
    pub fn insert(&self, key: Key, v: Arc<V>, weight: u64, cost: u64) -> Gone<V> {
        let mut shard = self.shard(&key).write();
        let old = shard.take(&key);
        // A newer result of the same query starts with a part of the uses, so that old ones count less and less.
        let uses = match &old {
            Some(o) => (o.uses.load(Relaxed) / 2).max(1),
            None => shard.recall(&key) + 1,
        };
        let mut gone = Gone { replaced: old.map(|o| o.v), evicted: vec![] };
        if weight > shard.capacity {
            gone.evicted.push(v);
            return gone;
        }
        shard.shrink(weight, &mut gone.evicted);
        let mut s = Slot {
            v,
            weight,
            density: (cost + 1) as f32 / weight.max(1) as f32,
            uses: AtomicU32::new(uses),
            base: AtomicU64::new(shard.level),
            place: 0,
        };
        s.place = s.worth();
        shard.weight += weight;
        shard.order.insert((s.place, key));
        shard.map.insert(key, s);
        gone
    }
    pub fn remove_if(&self, key: &Key, f: impl FnOnce(&V) -> bool) -> Option<Arc<V>> {
        let mut s = self.shard(key).write();
        if !f(&s.map.get(key)?.v) {
            return None;
        }
        s.take(key).map(|s| s.v)
    }
    pub fn retain(&self, f: impl Fn(&V) -> bool) {
        for s in &self.shards {
            // Freed after the lock is released.
            let mut out = vec![];
            let mut s = s.write();
            let keys: Vec<Key> = s.map.iter().filter(|(_, s)| !f(&s.v)).map(|(k, _)| *k).collect();
            out.extend(keys.iter().filter_map(|k| s.take(k)));
            drop(s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn what_leaves() {
        let r = Room::new(1000, 1);
        let put =
            |k: u128, w: u64, c: u64| r.insert(k, Arc::new(k), w, c).evicted.iter().map(|v| **v).collect::<Vec<_>>();
        assert!(put(1, 400, 10).is_empty() && put(2, 400, 1000).is_empty() && put(3, 200, 10).is_empty());
        // The least time saved per byte.
        assert_eq!(put(4, 100, 10), [1]);
        // Used often enough, a cheap one stays, too.
        (0..200).for_each(|_| assert_eq!(r.get(&3).as_deref(), Some(&3)));
        assert_eq!(put(5, 400, 5), [4]);
        assert_eq!(put(6, 400, 500), [5]);
        assert_eq!((r.weight(), r.len(), r.capacity()), (1000, 3, 1000));
        // Something expensive that nobody uses any more does not stay forever.
        let mut n = 7;
        while r.peek(&2).is_some() {
            put(n, 400, 100);
            n += 1;
            assert!(n < 100);
        }
        // In place of itself.
        let g = r.insert(3, Arc::new(33), 300, 1);
        assert_eq!((g.replaced.as_deref(), r.get(&3).as_deref()), (Some(&3), Some(&33)));
        assert_eq!(put(99, 1001, 1), [99]);
        assert!(r.remove_if(&3, |v| *v == 3).is_none() && r.remove_if(&3, |v| *v == 33).is_some());
        assert!(!r.set_capacity(300).is_empty() && r.weight() <= 300);
        r.retain(|_| false);
        assert_eq!((r.len(), r.weight(), r.shards[0].read().order.len()), (0, 0, 0));
    }

    /// Part of the database time that is left, and of the queries that ask the database.
    fn simulate(costs: bool, once: bool, by_value: bool) -> (f64, f64) {
        #[derive(Clone)]
        struct Size;
        impl quick_cache::Weighter<Key, u64> for Size {
            fn weight(&self, _: &Key, v: &u64) -> u64 {
                *v
            }
        }
        let room = Room::new(10 << 20, 4);
        // As many parts as ours. Its own choice depends on the number of CPUs.
        let mut o = quick_cache::OptionsBuilder::new();
        o.estimated_items_capacity(5_000).weight_capacity(10 << 20).shards(4);
        let usual = quick_cache::sync::Cache::<Key, u64, _>::with_options(
            o.build().unwrap(),
            Size,
            quick_cache::DefaultHashBuilder::default(),
            quick_cache::sync::DefaultLifecycle::default(),
        );
        let unit = |n: u64| (mix(n as u128) >> 11) as f64 / (1u64 << 53) as f64;
        let normal = |n: u64| (-2.0 * (1.0 - unit(n)).ln()).sqrt() * (std::f64::consts::TAU * unit(n ^ 1 << 40)).cos();
        let mut sum = 0.0;
        let popular: Vec<f64> = (1..=20_000)
            .map(|i| {
                sum += (i as f64).powf(-0.9);
                sum
            })
            .collect();
        let (mut left, mut all, mut missed, n) = (0.0, 0.0, 0.0, 200_000);
        for i in 0..n {
            let x = unit(i + (1 << 50)) * sum;
            let k = if once && i % 2 == 0 { i + 1_000_000 } else { popular.partition_point(|p| *p < x) as u64 };
            let size = 1000 + (2000.0 * (1.5 * normal(k + (1 << 20))).exp()).min(1e6) as u64;
            let cost = if costs { 1000.0 * 2000f64.powf(unit(k + (1 << 30))) } else { 5000.0 };
            all += cost;
            let found = if by_value { room.get(&(k as Key)).is_some() } else { usual.get(&(k as Key)).is_some() };
            if !found {
                (left, missed) = (left + cost, missed + 1.0);
                if by_value {
                    room.insert(k as Key, Arc::new(()), size, cost as u64);
                } else {
                    usual.insert(k as Key, size);
                }
            }
        }
        (left / all, missed / n as f64)
    }

    #[test]
    fn saves_more_time_than_the_usual_order() {
        for (costs, once, better) in [(true, false, 0.8), (false, false, 1.1), (true, true, 1.0), (false, true, 1.1)] {
            let (new, old) = (simulate(costs, once, true), simulate(costs, once, false));
            println!("costs differ {costs}, half asked once {once}: {new:.3?} instead of {old:.3?}");
            assert!(new.0 < old.0 * better, "{costs} {once}: {new:?} {old:?}");
        }
    }
}
