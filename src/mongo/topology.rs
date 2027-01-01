//! What a MongoDB server says about its role, and who the primary is.
//!
//! `hello` needs no login, and tells everything. Each election has a new term, so a former primary that is cut off, and
//! still takes writes, has a lower one than the new: the same as the timeline of PostgreSQL.

use super::auth::Own;
use super::bson::{Build, elems, get};
use super::changes::{admin, text};
use super::exchange::ask;
use crate::pgsql::topology::{self as pg, Wal};
use crate::topology::{Decision, Facts, Source};
use anyhow::Result;
use bytes::Bytes;
use std::time::Duration;

/// What it says now, and what to send to wait for news.
pub async fn facts(own: &mut Own) -> Result<(Facts, Option<Vec<u8>>)> {
    let r = ask(&mut own.c, &admin(Build::default().int("hello", 1))).await?;
    Ok((read(&r), get(&r, "topologyVersion").and_then(|t| t.doc()).map(|t| t.to_vec())))
}

/// Until the role changes, or this time has passed.
pub async fn wait(own: &mut Own, version: &[u8], time: Duration) -> Result<Bytes> {
    let ms = time.as_millis() as i64;
    ask(&mut own.c, &admin(Build::default().int("hello", 1).doc("topologyVersion", version).long("maxAwaitTimeMS", ms)))
        .await
}

fn read(r: &[u8]) -> Facts {
    let yes = |k: &str| get(r, k).is_some_and(|e| e.yes());
    let process = get(r, "topologyVersion").and_then(|t| get(t.doc()?, "processId")).map_or(&[][..], |p| p.val);
    let process: String = process.iter().map(|b| format!("{b:02x}")).collect();
    let set = text(r, "setName");
    let mut f = Facts { id: format!("{process} {}", text(r, "me")), ..Default::default() };
    if text(r, "msg") == "isdbgrid" {
        f.router = true;
        f.lag_ms = Some(0);
        return f;
    }
    if set.is_empty() {
        f.wal = Some(Wal { system: format!("single server {process}"), ..Default::default() });
        return f;
    }
    f.read_only = !yes("isWritablePrimary");
    if f.read_only {
        f.source = Some(Source { address: text(r, "primary").into(), running: yes("secondary"), ..Default::default() });
    }
    for k in ["hosts", "passives"] {
        let all = get(r, k).and_then(|h| h.array());
        f.peers.extend(all.iter().flat_map(|a| elems(a)).filter_map(|h| Some((h.str()?.to_string(), None))));
    }
    // Others have no data, or not yet.
    if !f.read_only || yes("secondary") {
        let last = get(r, "lastWrite").and_then(|w| get(w.doc()?, "opTime"));
        let of = |k: &str| last.as_ref().and_then(|l| get(l.doc()?, k));
        f.wal = Some(Wal {
            system: set.into(),
            timeline: of("t").and_then(|t| t.int()).unwrap_or(0).max(0) as u32,
            lsn: of("ts").filter(|t| t.t == 17).map_or(0, |t| u64::from_le_bytes(t.val.try_into().unwrap())),
        });
    }
    f
}

/// Roles from what the servers say: see `pgsql::topology::decide`.
pub fn decide(s: &[Option<Facts>], last: Option<usize>, was: &[usize], top: &Option<Wal>, max_lag: u64) -> Decision {
    let routers: Vec<usize> = (0..s.len()).filter(|i| s[*i].as_ref().is_some_and(|f| f.router)).collect();
    if !routers.is_empty() {
        // Any will do. Cursors and transactions are on one, so always the same.
        return Decision {
            kind: "sharded cluster",
            primary: last.filter(|l| routers.contains(l)).or(routers.first().copied()),
            reads: routers,
            ..Default::default()
        };
    }
    let d = pg::decide(s, last, was, top, max_lag);
    if s.iter().all(|f| f.is_none()) {
        return Decision { problem: Some(("no server answers", vec![])), ..d };
    }
    let member = |f: &Option<Facts>| f.as_ref().is_some_and(|f| !f.peers.is_empty());
    Decision { kind: if s.iter().any(member) { "replica set" } else { "single" }, ..d }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn hello(primary: bool, secondary: bool, term: i64, at: u32) -> Vec<u8> {
        let ts = [&[17][..], b"ts\0", &((at as u64) << 32).to_le_bytes()].concat();
        let time = Build::default().raw(&ts).long("t", term).end();
        let host = [&[2][..], b"0\0", &4i32.to_le_bytes(), b"b:1\0"].concat();
        let hosts = [&[4][..], b"hosts\0", &Build::default().raw(&host).end()].concat();
        Build::default()
            .str("setName", "rs")
            .str("me", "a:1")
            .bool("isWritablePrimary", primary)
            .bool("secondary", secondary)
            .raw(&hosts)
            .doc("lastWrite", &Build::default().doc("opTime", &time).end())
            .end()
    }

    #[test]
    fn roles() {
        let f = |p, s, t| Some(read(&hello(p, s, t, 7)));
        let p = f(true, false, 3);
        let w = p.as_ref().unwrap().wal.clone().unwrap();
        assert_eq!((w.system.as_str(), w.timeline, w.lsn > 0), ("rs", 3, true));
        assert_eq!(p.as_ref().unwrap().peers, [("b:1".to_string(), None)]);
        // Starting, or removed from the set.
        assert!(f(false, false, 3).unwrap().wal.is_none());
        let d = decide(&[f(false, true, 3), p.clone()], None, &[], &None, 10_000);
        assert_eq!((d.kind, d.primary), ("replica set", Some(1)));
        // Cut off, and does not know it yet.
        let d = decide(&[p.clone(), f(true, false, 4)], Some(0), &[], &None, 10_000);
        assert_eq!(d.primary, Some(1));
        let router = Some(read(&Build::default().str("msg", "isdbgrid").end()));
        let go = |s: &[Option<Facts>], last| decide(s, last, &[], &None, 10_000).primary;
        assert_eq!(go(&[router.clone(), router.clone()], Some(1)), Some(1));
        assert_eq!(go(&[router.clone(), None], Some(1)), Some(0));
        assert_eq!(go(&[None, None], Some(1)), Some(1));
        let one = Some(read(&Build::default().bool("isWritablePrimary", true).end()));
        assert_eq!(decide(&[one], None, &[], &None, 10_000).kind, "single");
    }
}
