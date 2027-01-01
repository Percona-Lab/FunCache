//! Connections at other proxies. A client that wants to end a query opens a new connection for that, and behind a load
//! balancer it may come to another proxy than the one with the query.
//!
//! MySQL: the ids that clients get contain a number of the proxy, which it has reserved in FoundationDB. Another proxy
//! asks there for the id that the server knows, and then sends the KILL itself, with the privileges of its client.
//! PostgreSQL: clients have the key that the server gave, so any proxy can pass it on, without FoundationDB.

use crate::app::{App, Common};
use crate::topology::Server;
use serde::{Deserialize, Serialize};
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Duration;
use tokio::time::{sleep, timeout};

/// Ids for clients start here, far above the ids a server hands out.
pub const FIRST: u32 = 0x8000_0000;
/// How many connections of a proxy can be told apart. What is left is for the number of the proxy.
const BITS: u32 = 20;
/// As many proxies. 0 = a proxy without a number.
pub const NUMBERS: u32 = 1 << (31 - BITS);
/// A number stays reserved for so long after its proxy was heard of.
#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
pub const LEASE_MS: u64 = 60_000;
const RENEW: Duration = Duration::from_secs(15);
/// So long a client waits for an answer from another proxy.
const PATIENCE: Duration = Duration::from_millis(2_500);

/// Who has this connection?
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Question {
    pub id: u32,
    pub group: String,
}
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Found {
    /// What the server calls this connection.
    pub id: u32,
    pub address: String,
    /// Of the server, if somebody looks after it.
    pub server: Option<String>,
}

/// Gives out ids.
pub struct Ids {
    /// Of this proxy.
    number: AtomicU32,
    next: AtomicU32,
    shared: bool,
}
impl Ids {
    /// `shared`: several proxies know each other through FoundationDB.
    pub fn new(shared: bool) -> Self {
        let mut b = [0; 4];
        // Somewhere, so that proxies that do not know each other rarely give out the same.
        let _ = aws_lc_rs::rand::fill(&mut b);
        Ids { number: AtomicU32::new(0), next: AtomicU32::new(u32::from_be_bytes(b)), shared }
    }
    pub fn next(&self) -> u32 {
        let n = self.next.fetch_add(1, Relaxed);
        if self.shared { FIRST | self.number.load(Relaxed) << BITS | n & ((1 << BITS) - 1) } else { FIRST | n }
    }
    /// The proxy that has given out this id, if that is another one that can be asked.
    fn other(&self, id: u32) -> Option<u32> {
        let n = (id & !FIRST) >> BITS;
        (self.shared && id >= FIRST && n > 0 && n != self.number.load(Relaxed)).then_some(n)
    }
}

fn id_of(s: &Server) -> Option<String> {
    Some(s.seen.load().facts.as_ref()?.id.clone()).filter(|i| !i.is_empty())
}
fn here(a: &App, id: u32) -> Option<Found> {
    let o = a.conn_ids.get(&id)?;
    Some(Found { id: o.id, address: o.server.address.clone(), server: id_of(&o.server) })
}

/// What the server calls the connection that clients know as `id`, if it is one to this server.
pub async fn real_id(a: &App, server: &Arc<Server>, id: u32) -> Option<u32> {
    let found = match a.common.ids.other(id) {
        None => here(a, id),
        Some(n) => {
            let q = Question { id, group: a.cfg.cluster.clone() };
            a.common.state.as_ref()?.ask_proxy(n, &q, PATIENCE).await.unwrap_or_else(|e| {
                tracing::warn!("asking another proxy for connection {id}: {e:#}");
                None
            })
        }
    }?;
    let same = match (&found.server, id_of(server)) {
        (Some(a), Some(b)) => *a == b,
        _ => found.address.eq_ignore_ascii_case(&server.address),
    };
    same.then_some(found.id)
}

/// Reserve a number, and answer what others ask, for as long as the process runs.
pub fn start(c: &Arc<Common>) {
    let Some(state) = c.state.clone() else { return };
    let c = c.clone();
    tokio::spawn(async move {
        loop {
            let old = c.ids.number.load(Relaxed);
            match state.claim_number(old).await {
                Ok(n) => {
                    if n != old {
                        tracing::debug!("this proxy has number {n}");
                        c.ids.number.store(n, Relaxed);
                    }
                    if n == 0 {
                        tracing::warn!("more than {} proxies: KILL works only at the proxy itself", NUMBERS - 1);
                    }
                }
                Err(e) => tracing::debug!("number of this proxy: {e:#}"),
            }
            let n = c.ids.number.load(Relaxed);
            if n == 0 {
                sleep(RENEW / 5).await;
                continue;
            }
            let answers = async {
                loop {
                    let answer = |q: &Question| {
                        c.groups.load().iter().find(|a| a.cfg.cluster == q.group).and_then(|a| here(a, q.id))
                    };
                    match state.answer_proxies(n, &answer).await {
                        Ok(more) => more.await,
                        Err(e) => {
                            tracing::debug!("questions of other proxies: {e:#}");
                            sleep(Duration::from_secs(1)).await;
                        }
                    }
                }
            };
            let _: Result<(), _> = timeout(RENEW, answers).await;
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ids_have_the_number_of_the_proxy() {
        let (a, b) = (Ids::new(true), Ids::new(true));
        assert_eq!(a.other(a.next()), None);
        a.number.store(5, Relaxed);
        b.number.store(NUMBERS - 1, Relaxed);
        a.next.store(u32::MAX - 1, Relaxed);
        for _ in 0..4 {
            let (x, y) = (a.next(), b.next());
            assert!(x >= FIRST && y >= FIRST);
            assert_eq!((a.other(x), b.other(x), a.other(y)), (None, Some(5), Some(NUMBERS - 1)));
        }
        assert_eq!(a.other(17), None);
        let alone = Ids::new(false);
        assert!(alone.next() >= FIRST && alone.other(u32::MAX).is_none());
    }
}
