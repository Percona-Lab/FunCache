//! A map with limited memory that keeps what saves the most time.
//!
//! When it is full, the entry with the least value for its size leaves. The value is how often it was used, times what
//! it costs to get it again. Values age: they are counted from the level that those who left had when the entry was used
//! last, so that something expensive which nobody wants any more leaves, too. This is known as GreedyDual-Size with
//! frequency. The test below compares it with the usual order by use alone.

use super::Key;
use hashbrown::HashTable;
use parking_lot::RwLock;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, AtomicU64, Ordering::Relaxed};

/// What is kept here knows its key, so that the map does not need a copy.
pub trait Keyed {
    fn key(&self) -> Key;
    /// The large piece of memory that it has.
    fn data(&self) -> &[u8] {
        &[]
    }
    /// Copy it to another place.
    fn move_data(&mut self) {}
}

/// Move something to another place, if nobody else has it now. Nobody notices.
fn relocate<V>(v: &mut Arc<V>) -> bool {
    let mut new = Arc::<V>::new_uninit();
    let (Some(from), Some(to)) = (Arc::get_mut(v), Arc::get_mut(&mut new)) else { return false };
    // SAFETY: `from` is a valid value that only we can reach, and `to` is a place for one. After the copy, the old place
    // is given back as something that is not dropped, so there is one owner at any time. `ManuallyDrop<V>` has the
    // layout of `V`.
    unsafe {
        std::ptr::copy_nonoverlapping(from, to.as_mut_ptr(), 1);
        let old = std::mem::replace(v, new.assume_init());
        drop(Arc::from_raw(Arc::into_raw(old).cast::<std::mem::ManuallyDrop<V>>()));
    }
    true
}

/// Keys are hashes already. Mixed all the same, as part of them chooses the shard.
pub fn mix(k: Key) -> u64 {
    let x = (k as u64 ^ (k >> 64) as u64).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^ x >> 32
}
/// For the tables, which need all bits to differ.
fn spread(x: u64) -> u64 {
    let x = x.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x ^ x >> 32
}

/// 40 bytes, and about as much again for all lists that it is in. There can be millions.
struct Slot<V> {
    v: Arc<V>,
    /// What decides about its place in the heap. Its real worth can be higher after further uses.
    place: u64,
    /// The level at the last use.
    base: AtomicU64,
    weight: u32,
    /// Microseconds per byte that every use saves.
    density: f32,
    uses: AtomicU32,
    /// Where it is in the heap.
    at: u32,
}
impl<V> Slot<V> {
    fn worth(&self) -> u64 {
        // Not negative, so the bits have the same order as the numbers.
        let base = f64::from_bits(self.base.load(Relaxed));
        (base + self.uses.load(Relaxed) as f64 * self.density as f64).to_bits()
    }
}

/// Bits for the number of uses in `Shard::past`. The others are part of the key.
const USES: u32 = 20;

struct Shard<V> {
    /// Part of the hash, and the number of the slot.
    find: HashTable<(u32, u32)>,
    slots: Vec<Slot<V>>,
    /// Numbers of slots, the one with the least worth first: a binary heap.
    heap: Vec<u32>,
    weight: u64,
    capacity: u64,
    /// The value of the last one that had to leave.
    level: u64,
    /// How often those were used that have left lately, in two generations. When one comes again, it is no stranger.
    past: [HashTable<u64>; 2],
}

/// Room for a quarter more, not for twice as many.
fn grow<T>(v: &mut Vec<T>) {
    if v.len() == v.capacity() {
        v.reserve_exact(v.len() / 4 + 8);
    }
}

impl<V: Keyed> Shard<V> {
    fn remember(&mut self, hash: u64, uses: u32) {
        // As many as there are here, or a few more.
        if self.past[0].len() > self.slots.len() / 2 + 16 {
            self.past.swap(0, 1);
            self.past[0] = HashTable::new();
        }
        self.recall(hash);
        let x = hash >> USES << USES | uses.min((1 << USES) - 1) as u64;
        self.past[0].insert_unique(spread(x >> USES), x, |x| spread(x >> USES));
    }
    fn recall(&mut self, hash: u64) -> u32 {
        let part = hash >> USES;
        let take = |p: &mut HashTable<u64>| Some(p.find_entry(spread(part), |x| x >> USES == part).ok()?.remove().0);
        let [a, b] = &mut self.past;
        take(a).or_else(|| take(b)).map_or(0, |x| x as u32 & ((1 << USES) - 1))
    }
    fn find(&self, hash: u64, is: impl Fn(&V) -> bool) -> Option<usize> {
        let part = hash as u32;
        let found = |x: &&(u32, u32)| x.0 == part && is(&self.slots[x.1 as usize].v);
        self.find.find(spread(part as u64), |x| found(&x)).map(|x| x.1 as usize)
    }
    fn by_key(&self, hash: u64, key: &Key) -> Option<usize> {
        self.find(hash, |v| v.key() == *key)
    }

    fn put(&mut self, at: usize, slot: u32) {
        self.heap[at] = slot;
        self.slots[slot as usize].at = at as u32;
    }
    fn place(&self, at: usize) -> u64 {
        self.slots[self.heap[at] as usize].place
    }
    fn up(&mut self, mut at: usize) {
        let me = self.heap[at];
        let place = self.slots[me as usize].place;
        while at > 0 && self.place((at - 1) / 2) > place {
            self.put(at, self.heap[(at - 1) / 2]);
            at = (at - 1) / 2;
        }
        self.put(at, me);
    }
    fn down(&mut self, mut at: usize) {
        let me = self.heap[at];
        let place = self.slots[me as usize].place;
        loop {
            let mut next = 2 * at + 1;
            if next + 1 < self.heap.len() && self.place(next + 1) < self.place(next) {
                next += 1;
            }
            if next >= self.heap.len() || self.place(next) >= place {
                break;
            }
            self.put(at, self.heap[next]);
            at = next;
        }
        self.put(at, me);
    }

    fn add(&mut self, hash: u64, s: Slot<V>) {
        self.weight += s.weight as u64;
        let n = self.slots.len() as u32;
        grow(&mut self.slots);
        grow(&mut self.heap);
        self.slots.push(s);
        self.heap.push(n);
        self.up(n as usize);
        self.find.insert_unique(spread(hash as u32 as u64), (hash as u32, n), |x| spread(x.0 as u64));
    }
    fn take(&mut self, slot: usize) -> Slot<V> {
        // Out of the heap: the last one gets its place.
        let at = self.slots[slot].at as usize;
        let last = self.heap.pop().expect("one per slot");
        if at < self.heap.len() {
            self.put(at, last);
            self.up(at);
            self.down(self.slots[last as usize].at as usize);
        }
        let part = mix(self.slots[slot].v.key()) as u32;
        if let Ok(x) = self.find.find_entry(spread(part as u64), |x| x.1 as usize == slot) {
            x.remove();
        }
        // The last slot moves to its number.
        let s = self.slots.swap_remove(slot);
        if let Some(moved) = self.slots.get(slot) {
            let (part, old) = (mix(moved.v.key()) as u32, self.slots.len() as u32);
            self.heap[moved.at as usize] = slot as u32;
            if let Some(x) = self.find.find_mut(spread(part as u64), |x| x.1 == old) {
                x.1 = slot as u32;
            }
        }
        self.weight -= s.weight as u64;
        // Give back what a cache that got much smaller does not need.
        if self.slots.capacity() > 64 && self.slots.len() < self.slots.capacity() / 4 {
            let n = self.slots.len() * 3 / 2;
            self.slots.shrink_to(n);
            self.heap.shrink_to(n);
            self.find.shrink_to(n, |x| spread(x.0 as u64));
        }
        s
    }
    /// Make room for this much.
    fn shrink(&mut self, more: u64, out: &mut Vec<Arc<V>>) {
        while self.weight + more > self.capacity {
            let Some(&first) = self.heap.first() else { return };
            let s = &mut self.slots[first as usize];
            let (now, place) = (s.worth(), s.place);
            if now > place {
                s.place = now;
                self.down(0);
                continue;
            }
            self.level = self.level.max(place);
            let s = self.take(first as usize);
            self.remember(mix(s.v.key()), s.uses.load(Relaxed));
            out.push(s.v);
        }
    }
}

/// Into how many parts to divide the memory: a power of two. Each must have room for several of the largest results.
///
/// At least as many as the CPUs need to stay out of each other's way. More in a large cache: the lists of a part are
/// copied when they grow, and whoever needs this part waits meanwhile. With 32 to 64 MB for each, that is short.
pub fn parts(size: u64, max_result: u64, per_cpu: u64) -> u32 {
    let cpus = std::thread::available_parallelism().map_or(4, |n| n.get() as u64);
    let most = (per_cpu * cpus).max(size >> 25).min(1 << 16);
    1 << (size / (4 * max_result.max(1))).clamp(1, most).ilog2()
}

pub struct Room<V> {
    shards: Box<[RwLock<Shard<V>>]>,
}

/// What had to go for a new entry.
pub struct Gone<V> {
    pub replaced: Option<Arc<V>>,
    pub evicted: Vec<Arc<V>>,
}

impl<V: Keyed> Room<V> {
    /// `parts`: a power of two. Each has its own lock, and its part of the memory.
    pub fn new(capacity: u64, parts: u32) -> Self {
        let n = parts.next_power_of_two();
        let shard = || Shard {
            find: HashTable::new(),
            slots: vec![],
            heap: vec![],
            weight: 0,
            capacity: capacity / n as u64,
            level: 0,
            past: Default::default(),
        };
        Room { shards: (0..n).map(|_| RwLock::new(shard())).collect() }
    }
    fn number(&self, hash: u64) -> usize {
        (hash >> 40) as usize & (self.shards.len() - 1)
    }
    fn shard(&self, hash: u64) -> &RwLock<Shard<V>> {
        &self.shards[self.number(hash)]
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
        self.shards.iter().map(|s| s.read().slots.len()).sum()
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
        let hash = mix(*key);
        let shard = self.shard(hash).read();
        let s = &shard.slots[shard.by_key(hash, key)?];
        s.uses.fetch_add(1, Relaxed);
        if s.base.load(Relaxed) != shard.level {
            s.base.store(shard.level, Relaxed);
        }
        Some(s.v.clone())
    }
    /// To look at it.
    pub fn peek(&self, key: &Key) -> Option<Arc<V>> {
        self.peek_hash(mix(*key), |v| v.key() == *key)
    }
    /// By `mix(key)`, for lists that do not keep the whole key.
    pub fn peek_hash(&self, hash: u64, is: impl Fn(&V) -> bool) -> Option<Arc<V>> {
        let shard = self.shard(hash).read();
        shard.find(hash, |v| mix(v.key()) == hash && is(v)).map(|i| shard.slots[i].v.clone())
    }
    pub fn all(&self) -> Vec<Arc<V>> {
        let mut out = vec![];
        for s in &self.shards {
            out.extend(s.read().slots.iter().map(|s| s.v.clone()));
        }
        out
    }

    /// `cost`: microseconds to get it again. Something too large is evicted at once.
    pub fn insert(&self, v: Arc<V>, weight: u64, cost: u64) -> Gone<V> {
        let key = v.key();
        let hash = mix(key);
        let mut shard = self.shard(hash).write();
        let old = shard.by_key(hash, &key).map(|i| shard.take(i));
        // A newer result of the same query starts with a part of the uses, so that old ones count less and less.
        let uses = match &old {
            Some(o) => (o.uses.load(Relaxed) / 2).max(1),
            None => shard.recall(hash) + 1,
        };
        let mut gone = Gone { replaced: old.map(|o| o.v), evicted: vec![] };
        let small = u32::try_from(weight).ok().filter(|_| weight <= shard.capacity);
        let Some(small) = small else {
            gone.evicted.push(v);
            return gone;
        };
        shard.shrink(weight, &mut gone.evicted);
        let mut s = Slot {
            v,
            place: 0,
            base: AtomicU64::new(shard.level),
            weight: small,
            density: (cost + 1) as f32 / weight.max(1) as f32,
            uses: AtomicU32::new(uses),
            at: 0,
        };
        s.place = s.worth();
        shard.add(hash, s);
        gone
    }
    pub fn remove_if(&self, key: &Key, f: impl Fn(&V) -> bool) -> Option<Arc<V>> {
        self.remove_hash(mix(*key), |v| v.key() == *key && f(v))
    }
    pub fn remove_hash(&self, hash: u64, is: impl Fn(&V) -> bool) -> Option<Arc<V>> {
        let mut s = self.shard(hash).write();
        let i = s.find(hash, |v| mix(v.key()) == hash && is(v))?;
        Some(s.take(i).v)
    }
    /// The same for many, in another order: what is in the same part of the cache goes together.
    pub fn remove_all<T>(&self, list: &mut [(u64, T)], is: impl Fn(&V, &T) -> bool) -> Vec<Arc<V>> {
        // Few at a time, as others wait for the lock.
        const STEP: usize = 32;
        list.sort_unstable_by_key(|x| self.number(x.0));
        let mut out = Vec::with_capacity(list.len());
        for some in list.chunk_by(|a, b| self.number(a.0) == self.number(b.0)).flat_map(|c| c.chunks(STEP)) {
            let mut s = self.shard(some[0].0).write();
            for (hash, x) in some {
                if let Some(i) = s.find(*hash, |v| mix(v.key()) == *hash && is(v, x)) {
                    out.push(s.take(i).v);
                }
            }
        }
        out
    }
    /// Move what is in pages that are partly free. `sparse` says it for each of these places.
    /// Returns how many pieces were moved.
    pub fn compact(&self, sparse: impl Fn(&[*const u8]) -> Vec<bool>) -> usize {
        // Few at a time, as others wait for the lock. What changes its number meanwhile is missed, which does not matter.
        const STEP: usize = 64;
        let mut n = 0;
        for s in &self.shards {
            let mut at = 0;
            loop {
                let mut s = s.write();
                let end = (at + STEP).min(s.slots.len());
                if at >= end {
                    break;
                }
                let some = &mut s.slots[at..end];
                let places: Vec<_> =
                    some.iter().flat_map(|s| [Arc::as_ptr(&s.v).cast::<u8>(), s.v.data().as_ptr()]).collect();
                for (s, x) in some.iter_mut().zip(sparse(&places).chunks(2)) {
                    if x[1] && !s.v.data().is_empty() {
                        if let Some(v) = Arc::get_mut(&mut s.v) {
                            v.move_data();
                            n += 1;
                        }
                    }
                    n += (x[0] && relocate(&mut s.v)) as usize;
                }
                at = end;
            }
        }
        n
    }
    pub fn retain(&self, f: impl Fn(&V) -> bool) {
        for s in &self.shards {
            // Freed after the lock is released.
            let mut out = vec![];
            let mut s = s.write();
            // From the end: the one that moves has been looked at.
            for i in (0..s.slots.len()).rev() {
                if !f(&s.slots[i].v) {
                    out.push(s.take(i));
                }
            }
            drop(s);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;

    /// Key, and something to tell two with the same key apart.
    impl Keyed for (Key, u32) {
        fn key(&self) -> Key {
            self.0
        }
    }

    /// Prints what the lists take for each entry, in a cache that has just been filled and in a full one that changes.
    #[test]
    #[ignore]
    fn measure() {
        let before = crate::memory::allocated().unwrap();
        let r = Room::<(Key, u32)>::new(150_000 * 100, 1);
        for n in 0..1_000_000 {
            r.insert(Arc::new((mix(n) as Key, 0)), 100, 1);
            if [100_000, 150_000, 200_000, 300_000, 500_000, 999_999].contains(&n) {
                let own = r.len() as u64 * 48;
                let all = crate::memory::allocated().unwrap() - before;
                let s = r.shards[0].read();
                let past = s.past.iter().map(|p| p.allocation_size()).sum::<usize>();
                println!("{n}: {} for each of {}", (all - own) as f64 / s.slots.len() as f64, s.slots.len());
                println!("  slots {} find {} past {past}", s.slots.capacity() * 40, s.find.allocation_size());
            }
        }
    }

    #[test]
    fn moves_without_a_trace() {
        struct Thing(Key, Box<[u8]>, Arc<()>);
        impl Keyed for Thing {
            fn key(&self) -> Key {
                self.0
            }
            fn data(&self) -> &[u8] {
                &self.1
            }
            fn move_data(&mut self) {
                self.1 = self.1.clone();
            }
        }
        let (r, count) = (Room::new(1 << 20, 4), Arc::new(()));
        for k in 0..1000 {
            r.insert(Arc::new(Thing(k, vec![k as u8; 50].into(), count.clone())), 100, 1);
        }
        let held = r.get(&7).unwrap();
        let places = |v: &Arc<Thing>| (Arc::as_ptr(v), v.data().as_ptr());
        let before = places(&held);
        // Not the one that somebody uses.
        assert_eq!(r.compact(|p| vec![true; p.len()]), 2 * 999);
        assert_eq!((places(&r.get(&7).unwrap()), Arc::strong_count(&held.2)), (before, 1001));
        assert!((0..1000).all(|k| r.get(&k).is_some_and(|v| v.0 == k && v.data() == [k as u8; 50])));
        assert_eq!(r.compact(|p| vec![false; p.len()]), 0);
        drop((r, held));
        assert_eq!(Arc::strong_count(&count), 1);
    }

    /// Everything agrees with a simple map, and the heap is in order, after many random changes.
    #[test]
    fn stays_consistent() {
        let r = Room::<(Key, u32)>::new(100_000, 1);
        let (mut m, mut x) = (BTreeMap::new(), 7u64);
        for n in 0..60_000u32 {
            x = spread(x + n as u64);
            let k = (x >> 20) as Key % 700;
            match x % 10 {
                0 => assert_eq!(r.remove_if(&k, |_| true).is_some(), m.remove(&k).is_some()),
                1..5 => assert_eq!(r.get(&k).map(|v| v.1), m.get(&k).map(|v: &(u32, u64)| v.0)),
                _ => {
                    let w = 100 + (x >> 40) % 400;
                    let gone = r.insert(Arc::new((k, n)), w, x >> 50);
                    assert_eq!(gone.replaced.map(|v| v.1), m.insert(k, (n, w)).map(|v| v.0));
                    gone.evicted.iter().for_each(|v| assert_eq!(m.remove(&v.0).unwrap().0, v.1));
                }
            }
            if n % 20_000 == 19_999 {
                r.retain(|v| v.0 % 20 == 0);
                m.retain(|k, _| k % 20 == 0);
            }
            if n % 100 == 0 || n % 20_000 > 19_990 {
                let s = r.shards[0].read();
                assert_eq!((s.slots.len(), s.find.len(), s.heap.len()), (m.len(), m.len(), m.len()));
                assert_eq!(s.weight, m.values().map(|v| v.1).sum::<u64>());
                assert!(m.iter().all(|(k, v)| s.slots[s.by_key(mix(*k), k).unwrap()].v.1 == v.0));
                assert!((0..m.len()).all(|i| s.slots[s.heap[i] as usize].at == i as u32));
                assert!((1..m.len()).all(|i| s.place((i - 1) / 2) <= s.place(i)));
            }
        }
    }

    #[test]
    fn many_leave_together() {
        let r = Room::<(Key, u32)>::new(1 << 30, 64);
        (0..10_000).for_each(|k| drop(r.insert(Arc::new((k, k as u32 % 3)), 100, 1)));
        // Every second one, but not those with another version, and some that are not there.
        let mut list: Vec<_> = (0..11_000).step_by(2).map(|k| (mix(k), 1)).collect();
        let out = r.remove_all(&mut list, |v, x| v.1 == *x);
        let mut gone: Vec<_> = out.iter().map(|v| v.0).collect();
        gone.sort();
        assert!(gone.iter().copied().eq((0..10_000).filter(|k| k % 2 == 0 && k % 3 == 1)));
        assert!((0..10_000).all(|k| r.peek(&k).is_some() != (k % 2 == 0 && k % 3 == 1)));
        assert_eq!((r.len(), r.weight()), (10_000 - gone.len(), (10_000 - gone.len() as u64) * 100));
    }

    #[test]
    fn how_many_parts() {
        let (mb, gb) = (1 << 20, 1 << 30);
        assert_eq!((parts(mb, 4 * mb, 4), parts(64 * mb, 4 * mb, 4)), (1, 4));
        for size in [16, 100, 1000] {
            let each = size * gb / parts(size * gb, 4 * mb, 4) as u64;
            assert!((16 * mb..=64 * mb).contains(&each), "{size} GB: {each}");
        }
        // Large results need large parts.
        assert!(100 * gb / parts(100 * gb, 64 * mb, 4) as u64 >= 256 * mb);
    }

    /// Prints the longest times of an insert, and the speed of removing, with few and with many parts.
    #[test]
    #[ignore]
    fn with_millions() {
        for parts in [32, 256] {
            let (r, mut times) = (Room::<(Key, u32)>::new(1 << 40, parts), vec![]);
            let n = 20_000_000;
            for k in 0..n {
                let (v, t) = (Arc::new((mix(k) as Key, 0)), std::time::Instant::now());
                r.insert(v, 1000, 1);
                times.push(t.elapsed().as_micros() as u32);
            }
            let total = times.iter().map(|t| *t as f64).sum::<f64>() / 1e6;
            times.sort_unstable_by(|a, b| b.cmp(a));
            println!(
                "{parts} parts: longest {:?} us, all {total:.1} s",
                times.iter().step_by(8).take(8).collect::<Vec<_>>()
            );
            let t = std::time::Instant::now();
            (0..1_000_000).for_each(|k| _ = r.remove_hash(mix(mix(k) as Key), |_| true));
            let (one, t) = (t.elapsed(), std::time::Instant::now());
            let mut all: Vec<_> = (1_000_000..2_000_000).map(|k| (mix(mix(k) as Key), ())).collect();
            let out = all.chunks_mut(1 << 14).map(|c| r.remove_all(c, |_, _| true).len()).sum::<usize>();
            println!("  a million removed: one by one {one:?}, together {:?} ({out})", t.elapsed());
        }
    }

    #[test]
    fn what_leaves() {
        let r = Room::new(1000, 1);
        let put =
            |k: u128, w: u64, c: u64| r.insert(Arc::new((k, 0)), w, c).evicted.iter().map(|v| v.0).collect::<Vec<_>>();
        assert!(put(1, 400, 10).is_empty() && put(2, 400, 1000).is_empty() && put(3, 200, 10).is_empty());
        // The least time saved per byte.
        assert_eq!(put(4, 100, 10), [1]);
        // Used often enough, a cheap one stays, too.
        (0..200).for_each(|_| assert!(r.get(&3).is_some()));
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
        let g = r.insert(Arc::new((3, 1)), 300, 1);
        assert_eq!((g.replaced.as_deref(), r.get(&3).as_deref()), (Some(&(3, 0)), Some(&(3, 1))));
        assert_eq!(put(99, 1001, 1), [99]);
        assert!(r.remove_if(&3, |v| v.1 == 0).is_none() && r.remove_if(&3, |v| v.1 == 1).is_some());
        assert!(!r.set_capacity(300).is_empty() && r.weight() <= 300);
        r.retain(|_| false);
        assert_eq!((r.len(), r.weight(), r.shards[0].read().heap.len()), (0, 0, 0));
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
                    room.insert(Arc::new((k as Key, 0)), size, cost as u64);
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
