//! The shared cache: nodes that keep results in memory, for all proxies.
//!
//! Every proxy calculates for itself which node a result belongs to, so each result has one place. When nodes come or go,
//! the others hand over what has another place now. The list of nodes is in FoundationDB. `route` is what makes adding and removing nodes cheap.

pub mod server;
pub mod store;
pub mod wire;

mod client;
pub use client::Peer;

use crate::cache::Key;
use crate::cache::fdb::Fdb;
use crate::sharing::Avg;
use crate::stats::now_ms;
use anyhow::Result;
use arc_swap::ArcSwap;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::time::Duration;

/// A connection on which nothing comes for this long is given up by a node.
const QUIET: Duration = Duration::from_secs(3);
/// A node that has not said for this long that it is there, and does not answer either, is forgotten.
const FORGET_MS: u64 = 60_000;

/// What the list says about a node.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Record {
    /// A node that comes back with the same name has the same part of the results again. Empty: the address, as in
    /// versions before 27.1.2, which also do not know this field.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub name: String,
    /// Where proxies connect to.
    pub address: String,
    pub size: u64,
    /// When it started, ms since epoch.
    pub joined: u64,
    pub seen: u64,
    pub leaving: bool,
    /// Made at the start. Proxies accept no other.
    pub cert: Vec<u8>,
    /// Version of the protocol.
    #[serde(default = "first", skip_serializing_if = "is_first")]
    pub wire: u16,
}
/// Versions before 27.1.2 do not say it.
fn first() -> u16 {
    1
}
fn is_first(v: &u16) -> bool {
    *v == first()
}

impl Record {
    pub fn name(&self) -> &str {
        if self.name.is_empty() { &self.address } else { &self.name }
    }
    /// The same process, not only the same name.
    pub fn is(&self, other: &Record) -> bool {
        self.name() == other.name() && self.joined == other.joined
    }
    /// For people.
    pub fn label(&self) -> String {
        if self.name() == self.address { self.address.clone() } else { format!("{} ({})", self.name, self.address) }
    }
    /// It has not said for long that it is there.
    pub fn forgotten(&self) -> bool {
        self.seen + FORGET_MS < now_ms()
    }
}

/// How much a key belongs to a node: it goes to the one with the highest number. A node of twice the size gets twice as many. If one
/// is added or lost, only its keys move. Must be the same in all proxies, also of other versions.
fn score(node: &str, size: u64, key: Key) -> f64 {
    let name = node.bytes().fold(0xcbf2_9ce4_8422_2325u64, |h, b| (h ^ b as u64).wrapping_mul(0x100_0000_01b3));
    let mut x = name ^ (key >> 64) as u64;
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    // Between 0 and 1, never one of them.
    let part = ((x >> 11) as f64 + 0.5) / (1u64 << 53) as f64;
    -(size.max(1) as f64) / part.ln()
}

/// Where to look for a result.
pub struct Route {
    pub owner: Arc<Peer>,
    /// It may still have the result from the time when the key belonged to it.
    pub before: Option<Arc<Peer>>,
}

/// What `choose` needs to know of a node.
struct Candidate {
    score: f64,
    leaving: bool,
    /// When it started to get results.
    since: u64,
    /// See `NodeStats::settled`.
    settled: u64,
}

/// Proxies and nodes learn of a change at different moments.
pub const LAG_MS: u64 = 2_000;

/// Which of these nodes has the key now, and which one may have had it when a result that is still valid was stored?
fn choose(all: &[Candidate], now: u64, ttl_ms: u64) -> Option<(usize, Option<usize>)> {
    let best = |f: &dyn Fn(&Candidate) -> bool| {
        let i = (0..all.len()).filter(|i| f(&all[*i]));
        i.max_by(|a, b| all[*a].score.total_cmp(&all[*b].score))
    };
    let owner = best(&|c| !c.leaving)?;
    let o = &all[owner];
    // A node on its way out had all keys for which it comes first.
    if let Some(b) = best(&|c| c.leaving && c.score > o.score) {
        return Some((owner, Some(b)));
    }
    // Before a new node came, the next one had its keys. It hands them over, but that takes a while. What was stored
    // before is over after its TTL anyway.
    let new = now.saturating_sub(o.since) < ttl_ms;
    let before = new.then(|| best(&|c| c.since < o.since && c.score < o.score)).flatten();
    Some((owner, before.filter(|b| all[*b].settled < o.since + LAG_MS)))
}

pub struct Cluster {
    state: Arc<Fdb>,
    pub timeout: client::Patience,
    peers: ArcSwap<Vec<Arc<Peer>>>,
    /// How long a lookup takes, in microseconds.
    pub look: Avg,
    /// Results found at the node that had the key before.
    pub moved_results: AtomicU64,
}

impl Cluster {
    pub fn new(state: Arc<Fdb>, timeout: Duration) -> Arc<Self> {
        Arc::new(Cluster {
            state,
            timeout: client::Patience::new(timeout),
            peers: Default::default(),
            look: Default::default(),
            moved_results: AtomicU64::new(0),
        })
    }

    /// Follow the list of nodes. Returns when those in it are connected, or after a short while.
    pub async fn start(self: &Arc<Self>) {
        let c = self.clone();
        let (tx, rx) = tokio::sync::oneshot::channel();
        tokio::spawn(async move {
            let mut first = Some(tx);
            let mut failed = false;
            loop {
                match c.refresh().await {
                    Ok(changed) => {
                        first.take().map(|t| t.send(()));
                        failed = false;
                        // The timeout covers a lost watch, and nodes that are gone without a word.
                        let _ = tokio::time::timeout(Duration::from_secs(5), changed).await;
                    }
                    Err(e) => {
                        if !std::mem::replace(&mut failed, true) {
                            tracing::warn!("cannot read the list of cache nodes, keeping the present one: {e:#}");
                        }
                        tokio::time::sleep(Duration::from_secs(1)).await;
                    }
                }
            }
        });
        let _ = tokio::time::timeout(Duration::from_secs(1), rx).await;
        for _ in 0..30 {
            if self.all().iter().all(|p| p.up()) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    }

    async fn refresh(&self) -> Result<crate::cache::fdb::Changed> {
        let secret = self.state.node_secret().await?;
        let (list, changed) = self.state.follow_nodes().await?;
        let old = self.all();
        let mut new = vec![];
        for r in list {
            let known = old.iter().find(|p| p.record.is(&r));
            if r.forgotten() && !known.is_some_and(|p| p.up()) {
                if known.is_some() {
                    tracing::warn!(cache_node = r.label(), "cache node {} is forgotten", r.label());
                }
                continue;
            }
            new.push(match known {
                Some(p) => {
                    if r.leaving && !p.leaving.swap(true, Relaxed) {
                        tracing::info!(cache_node = r.label(), "cache node {} is leaving", r.label());
                    }
                    p.clone()
                }
                None => {
                    // One with the same name is the same after a restart, so its connections are of no use any more.
                    tracing::info!(cache_node = r.label(), "cache node {}: {} MB", r.label(), r.size >> 20);
                    Peer::connect(r, secret, self.timeout.clone())
                }
            });
        }
        for p in old.iter().filter(|p| !new.iter().any(|n| n.record.name() == p.record.name())) {
            tracing::info!(cache_node = p.record.label(), "cache node {} is gone", p.record.label());
        }
        self.peers.store(Arc::new(new));
        Ok(changed)
    }

    pub fn all(&self) -> Arc<Vec<Arc<Peer>>> {
        self.peers.load_full()
    }
    pub fn up(&self) -> Vec<Arc<Peer>> {
        self.peers.load().iter().filter(|p| p.up()).cloned().collect()
    }
    /// Which nodes take results now, to notice changes.
    pub fn present(&self) -> Vec<(String, u64)> {
        let on = |p: &&Arc<Peer>| p.up() && !p.leaving.load(Relaxed);
        self.peers.load().iter().filter(on).map(|p| (p.record.name().to_string(), p.since())).collect()
    }
    pub fn any_up(&self) -> bool {
        self.peers.load().iter().any(|p| p.up())
    }

    /// Memory of the nodes that answer.
    pub fn size(&self) -> u64 {
        self.peers.load().iter().filter(|p| p.up()).map(|p| p.record.size).sum()
    }

    /// The node for a key. While one is away, another takes its place. Two proxies may see this differently for a moment: then
    /// both run a query, and one result stays unused.
    pub fn route(&self, key: Key, ttl_ms: u64) -> Option<Route> {
        let peers = self.peers.load();
        let mut up: Vec<&Arc<Peer>> = Vec::with_capacity(peers.len());
        up.extend(peers.iter().filter(|p| p.up()));
        let one = |p: &&Arc<Peer>| Candidate {
            score: score(p.record.name(), p.record.size, key),
            leaving: p.leaving.load(Relaxed),
            since: p.since(),
            settled: p.stats.load().settled,
        };
        let all: Vec<_> = up.iter().map(one).collect();
        let (owner, before) = choose(&all, now_ms(), ttl_ms)?;
        Some(Route { owner: up[owner].clone(), before: before.map(|b| up[b].clone()) })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn keys() -> impl Iterator<Item = Key> {
        (1..20_000u128).map(|i| i.wrapping_mul(0x9e37_79b9_7f4a_7c15_f39c_c060_5ced_c835))
    }

    #[test]
    fn nodes_share_the_keys_by_size() {
        let nodes = [("10.0.0.1:3390", 1), ("10.0.0.2:3390", 1), ("10.0.0.3:3390", 2), ("10.0.0.4:3390", 4)];
        let owner = |n: usize, k| {
            (0..n).max_by(|a, b| {
                let s = |i: usize| score(nodes[i].0, nodes[i].1 << 30, k);
                s(*a).total_cmp(&s(*b))
            })
        };
        let mut n = [0; 4];
        for k in keys() {
            let (all, less) = (owner(4, k).unwrap(), owner(3, k).unwrap());
            n[all] += 1;
            assert!(all == 3 || all == less, "a key moved for no reason");
        }
        for (i, want) in [2500, 2500, 5000, 10000].into_iter().enumerate() {
            assert!((want * 92 / 100..want * 108 / 100).contains(&n[i]), "{n:?}");
        }
    }

    #[test]
    fn where_a_result_may_still_be() {
        let c = |score, leaving, since| Candidate { score, leaving, since, settled: 94_000 };
        let now = 100_000;
        // Nothing has changed lately.
        assert_eq!(choose(&[c(1.0, false, 5), c(2.0, false, 6)], now, 10_000), Some((1, None)));
        // The owner is new: the next one had the key, unless it is newer still.
        assert_eq!(choose(&[c(1.0, false, 5), c(2.0, false, 95_000)], now, 10_000), Some((1, Some(0))));
        assert_eq!(choose(&[c(1.0, false, 5), c(2.0, false, 95_000)], now, 4_000), Some((1, None)));
        // It has handed over everything.
        let done = Candidate { settled: 98_000, ..c(1.0, false, 5) };
        assert_eq!(choose(&[done, c(2.0, false, 95_000)], now, 10_000), Some((1, None)));
        let three = [c(1.0, false, 5), c(3.0, false, 95_000), c(2.0, false, 96_000)];
        assert_eq!(choose(&three, now, 10_000), Some((1, Some(0))));
        // One that leaves gets nothing, but is asked for its keys, not for others.
        assert_eq!(choose(&[c(1.0, false, 5), c(2.0, true, 6)], now, 10_000), Some((0, Some(1))));
        assert_eq!(choose(&[c(3.0, false, 5), c(2.0, true, 6)], now, 10_000), Some((0, None)));
        assert_eq!(choose(&[c(2.0, true, 6)], now, 10_000), None);
    }
}
