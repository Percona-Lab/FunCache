//! Which server gets the writes, if several could: the proxies of a server group agree on it, so that not each of them
//! goes by what it has seen itself. The choice is in FoundationDB, and changes only when that server cannot be used.

use crate::cache::fdb::Fdb;
use crate::topology::Topology;
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Choice {
    /// What the server says it is, since its address can change.
    pub id: String,
    pub address: String,
    /// When the last choices were made, in milliseconds.
    #[serde(default)]
    pub changes: Vec<u64>,
}

/// If one proxy reaches only this server and another only that one, they must not take turns forever.
const MOST: usize = 5;
const WITHIN_MS: u64 = 60_000;

impl Choice {
    /// After this one. None: there were too many lately.
    pub fn next(old: Option<&Choice>, id: &str, address: &str, now: u64) -> Option<Choice> {
        let mut changes: Vec<u64> = old.map(|o| o.changes.clone()).unwrap_or_default();
        changes.retain(|t| t + WITHIN_MS > now);
        if changes.len() >= MOST {
            return None;
        }
        changes.push(now);
        Some(Choice { id: id.into(), address: address.into(), changes })
    }
}

/// What this proxy knows of it.
#[derive(Default)]
pub struct Agreed {
    /// There are others that may have a choice: with FoundationDB.
    pub on: bool,
    /// Their choice has been read.
    pub known: bool,
    /// FoundationDB does not answer: each proxy decides for itself.
    pub away: bool,
    pub choice: Option<Choice>,
}

/// Who has decided, for people.
pub const SERVERS: &str = "the servers";
pub const SETTING: &str = "backend.writer";
pub const PROXIES: &str = "all proxies together";
pub const ALONE: &str = "this proxy";

/// Follow the choice of the others, and make one when there is none or the server cannot be used.
pub async fn agree(t: Arc<Topology>, state: Arc<Fdb>) {
    let mut wishes = t.wish.subscribe();
    let longest = Duration::from_secs(2);
    loop {
        match tokio::time::timeout(longest, state.writer()).await {
            Ok(Ok((choice, changed))) => {
                t.agreed(Some(choice));
                let mut changed = std::pin::pin!(tokio::time::timeout(Duration::from_secs(10), changed));
                loop {
                    tokio::select! {
                        _ = &mut changed => break,
                        _ = wishes.changed() => {}
                    }
                    let Some((id, address)) = wishes.borrow_and_update().clone() else { continue };
                    let old = t.choice();
                    if old.as_ref().is_some_and(|o| o.id == id) {
                        continue;
                    }
                    let r = state.choose_writer(old.as_ref().map(|o| &*o.id), &id, &address);
                    match tokio::time::timeout(longest, r).await {
                        Ok(Ok(c)) if c == old => {
                            tracing::debug!("the writer has changed too often, and stays");
                        }
                        Ok(Ok(c)) => t.agreed(Some(c)),
                        _ => break,
                    }
                }
            }
            _ => {
                t.agreed(None);
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        }
    }
}

/// The order for `backend.writer = "first"`: as in the configuration, and behind one name by address.
pub fn first<'a>(configured: &[String], servers: impl Iterator<Item = (usize, &'a str, &'a str)>) -> Option<usize> {
    let place: HashMap<&str, usize> = configured.iter().enumerate().map(|(i, a)| (a.as_str(), i)).collect();
    // Addresses in numbers: 10.0.0.9 comes before 10.0.0.10.
    let number = |a: &str| (a.parse::<std::net::SocketAddr>().ok(), a.to_string());
    servers
        .min_by_key(|(_, named, address)| (place.get(named).copied().unwrap_or(usize::MAX), number(address)))
        .map(|x| x.0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn not_too_often() {
        let mut c = None;
        for i in 0..MOST as u64 {
            c = Choice::next(c.as_ref(), &format!("s{i}"), "a", 1000 + i);
            assert!(c.is_some());
        }
        assert_eq!(Choice::next(c.as_ref(), "x", "a", 2000), None);
        assert_eq!(Choice::next(c.as_ref(), "x", "a", 1000 + WITHIN_MS).unwrap().changes.len(), MOST);
        // What an older or newer version wrote.
        let c: Choice = serde_json::from_str(r#"{"id":"a","address":"b","later":1}"#).unwrap();
        assert!(c.changes.is_empty());
    }

    #[test]
    fn order_of_the_configuration() {
        let conf = ["b:1".to_string(), "pods:1".to_string()];
        let of = |v: &[(usize, &str, &str)]| first(&conf, v.iter().copied());
        assert_eq!(
            of(&[(0, "pods:1", "10.0.0.10:1"), (1, "pods:1", "10.0.0.9:1"), (2, "found:1", "10.0.0.1:1")]),
            Some(1)
        );
        assert_eq!(of(&[(0, "pods:1", "10.0.0.10:1"), (1, "b:1", "b:1")]), Some(1));
        assert_eq!(of(&[]), None);
    }
}
