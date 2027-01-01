//! What a PostgreSQL server says about its role, and who the primary is.
//!
//! All servers of a cluster have the same system identifier. Each promotion starts a new timeline, so a former primary
//! that comes back, and still takes writes, has a lower one than the new.

use super::exchange::{Row, rows};
use crate::mysql::wire::Conn;
use crate::topology::{Decision, Facts, Source};
use anyhow::{Context, Result, ensure};
use serde::Serialize;

#[derive(Clone, Debug, Default, PartialEq, Serialize)]
pub struct Wal {
    pub system: String,
    pub timeline: u32,
    /// Written here, or replayed by a replica.
    #[serde(skip)]
    pub lsn: u64,
}

/// `reader`: the account that follows changes.
pub async fn facts(c: &mut Conn, reader: &str) -> Result<Facts> {
    let get = |r: &Row, name: &str| r.get(name).cloned().flatten().unwrap_or_default();
    // The number of a WAL file begins with the timeline, 8 digits. A checkpoint may know only the one before.
    let q = "select r::int r, (select system_identifier::text from pg_catalog.pg_control_system()) sys, \
        extract(epoch from pg_catalog.pg_postmaster_start_time())::text start, pg_catalog.current_setting('port') port, \
        case when r then pg_catalog.pg_last_wal_replay_lsn() else pg_catalog.pg_current_wal_flush_lsn() end::text lsn, \
        case when r then null else pg_catalog.left(pg_catalog.pg_walfile_name(pg_catalog.pg_current_wal_lsn()), 8) end tl, \
        (select timeline_id from pg_catalog.pg_control_checkpoint()) ctl, w.received_tli rtl, w.pid, w.status, \
        w.sender_host host, w.sender_port sport \
        from (select pg_catalog.pg_is_in_recovery() r offset 0) x left join pg_catalog.pg_stat_wal_receiver w on true";
    let r = rows(c, q).await?;
    let r = r.first().context("empty answer")?;
    ensure!(
        get(r, "pid").is_empty() || !get(r, "status").is_empty(),
        "the monitoring user may not see the state of replication: GRANT pg_monitor"
    );
    let n = |k: &str| get(r, k).parse::<u32>().unwrap_or(0);
    let replica = get(r, "r") == "1";
    let timeline = match u32::from_str_radix(&get(r, "tl"), 16) {
        Ok(t) => t,
        Err(_) => n("ctl").max(n("rtl")),
    };
    let port = get(r, "port");
    let mut f = Facts {
        id: format!("{}:{}:{port}", get(r, "sys"), get(r, "start")),
        read_only: replica,
        wal: Some(Wal { system: get(r, "sys"), timeline, lsn: super::changes::lsn(&get(r, "lsn")).unwrap_or(0) }),
        ..Default::default()
    };
    if replica {
        let host = get(r, "host");
        let address = if host.is_empty() { host } else { crate::pgsql::topology::address(&host, &get(r, "sport")) };
        // A Unix socket means something there only.
        if !address.is_empty() && !address.starts_with('/') {
            f.peers.push((address.clone(), None));
        }
        f.source = Some(Source { address, running: get(r, "status") == "streaming", ..Default::default() });
    }
    // Who follows this one. The port is a guess: usually all have the same.
    let q = "select distinct client_addr::text h, usename u from pg_catalog.pg_stat_replication where client_addr is not null \
        and application_name not in ('pg_basebackup', 'pg_receivewal') and pid not in (select active_pid \
        from pg_catalog.pg_replication_slots where slot_type = 'logical' and active_pid is not null)";
    for r in rows(c, q).await.unwrap_or_default() {
        if get(&r, "u") != reader || reader.is_empty() {
            let h = get(&r, "h");
            f.peers.push((address(h.split('/').next().unwrap_or(""), &port), None));
        }
    }
    Ok(f)
}

fn address(host: &str, port: &str) -> String {
    if host.contains(':') { format!("[{host}]:{port}") } else { format!("{host}:{port}") }
}

/// Roles from what the servers say. `last` = the primary so far, `was` = replicas in use so far. `top` = the cluster
/// and the highest timeline that was ever seen.
pub fn decide(s: &[Option<Facts>], last: Option<usize>, was: &[usize], top: &Option<Wal>, max_lag: u64) -> Decision {
    let up: Vec<(usize, &Facts, &Wal)> =
        s.iter().enumerate().filter_map(|(i, f)| f.as_ref().and_then(|f| Some((i, f, f.wal.as_ref()?)))).collect();
    let mut d = Decision { kind: "single", ..Default::default() };
    if up.is_empty() {
        // Perhaps only the monitoring fails. If the primary is really gone, connecting to it fails too.
        d.primary = last;
        d.problem = Some(("no server answers the monitoring user", vec![]));
        return d;
    }
    // The cluster that was used so far. At the start, the one with the most servers here; then the first.
    let count = |sys: &str| up.iter().filter(|x| x.2.system == sys).count();
    let known =
        top.as_ref().map(|t| t.system.as_str()).filter(|t| count(t) > 0 || last.is_some_and(|l| s[l].is_none()));
    let most = up.iter().map(|x| count(&x.2.system)).max().unwrap_or(0);
    let system = known.unwrap_or_else(|| &up.iter().find(|x| count(&x.2.system) == most).unwrap().2.system);
    let mine: Vec<_> = up.iter().filter(|x| x.2.system == system).collect();
    let highest =
        mine.iter().map(|x| x.2.timeline).chain(top.iter().filter(|t| t.system == system).map(|t| t.timeline));
    let highest = highest.max().unwrap_or(0);
    if mine.len() > 1 || mine.iter().any(|x| x.1.read_only) {
        d.kind = "streaming replication";
    }
    let writable: Vec<usize> = mine.iter().filter(|x| !x.1.read_only).map(|x| x.0).collect();
    let current: Vec<usize> = mine.iter().filter(|x| !x.1.read_only && x.2.timeline == highest).map(|x| x.0).collect();
    d.primary = match &current[..] {
        [one] => Some(*one),
        many => last.filter(|l| many.contains(l)),
    };
    if current.len() > 1 {
        d.candidates = current.clone();
    }
    let strange: Vec<usize> = up.iter().filter(|x| x.2.system != system).map(|x| x.0).collect();
    d.problem = match (&current[..], &writable[..]) {
        ([], []) => Some(("no server is writable", vec![])),
        ([], old) => Some(("the primary is missing; not used because others were promoted after it", old.to_vec())),
        ([_], _) if strange.is_empty() => None,
        ([_], _) => Some(("not used because it belongs to another cluster", strange)),
        (many, _) => Some(("several writable servers with the same timeline", many.to_vec())),
    };
    // Comes back into use only when it has clearly caught up, so that it does not change all the time.
    let in_time = |i: usize, l: u64| l <= if was.contains(&i) { max_lag } else { max_lag / 2 };
    if d.primary.is_some() {
        d.reads = mine
            .iter()
            .filter(|x| x.1.read_only && x.2.timeline == highest && x.1.lag_ms.is_some_and(|l| in_time(x.0, l)))
            .map(|x| x.0)
            .collect();
    }
    d
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sv(system: &str, timeline: u32, replica: bool, lag_ms: Option<u64>) -> Option<Facts> {
        let wal = Some(Wal { system: system.into(), timeline, lsn: 0 });
        Some(Facts { read_only: replica, wal, lag_ms, ..Default::default() })
    }

    #[test]
    fn roles() {
        let top = |t| Some(Wal { system: "a".into(), timeline: t, lsn: 0 });
        let go = |s: &[Option<Facts>], last, top: Option<Wal>| {
            let d = decide(s, last, &[], &top, 10_000);
            (d.primary, d.reads, d.problem.is_some())
        };
        let (p, r) = (sv("a", 1, false, None), sv("a", 1, true, Some(0)));
        assert_eq!(go(&[r.clone(), p.clone(), sv("a", 1, true, Some(6_000))], None, None), (Some(1), vec![0], false));
        assert_eq!(decide(&[p.clone(), sv("a", 1, true, Some(6_000))], None, &[1], &None, 10_000).reads, [1]);
        // How far it is behind is not known.
        assert_eq!(go(&[p.clone(), sv("a", 1, true, None)], None, None).1, [0usize; 0]);
        // The primary is gone, nobody has taken over yet.
        assert_eq!(go(&[None, r.clone()], Some(0), top(1)), (None, vec![], true));
        // Promoted. A third one still has the old timeline, then follows.
        let new = sv("a", 2, false, None);
        assert_eq!(go(&[None, new.clone(), r.clone()], Some(0), top(1)), (Some(1), vec![], false));
        assert_eq!(go(&[None, new.clone(), sv("a", 2, true, Some(0))], Some(1), top(2)), (Some(1), vec![2], false));
        // The former primary comes back and takes writes; also when the new one is out of sight, or at our start.
        assert_eq!(go(&[p.clone(), new.clone()], Some(1), top(2)), (Some(1), vec![], false));
        assert_eq!(go(&[p.clone(), None], Some(1), top(2)), (None, vec![], true));
        assert_eq!(go(&[p.clone(), new.clone()], None, None).0, Some(1));
        assert_eq!(go(&[p.clone(), sv("a", 2, true, Some(0))], None, None).0, None);
        // Two were promoted at the same time.
        assert_eq!(go(&[new.clone(), new.clone()], None, top(1)), (None, vec![], true));
        assert_eq!(go(&[new.clone(), new.clone()], Some(1), top(2)), (Some(1), vec![], true));
        // Another cluster at one of the addresses.
        let other = sv("b", 7, false, None);
        assert_eq!(go(&[p.clone(), r.clone(), other.clone()], None, None), (Some(0), vec![1], true));
        assert_eq!(go(&[None, other.clone()], Some(0), top(1)).0, None);
        // Everything was set up anew at the same addresses.
        assert_eq!(go(&[other], Some(0), top(1)).0, Some(0));
        assert_eq!(go(&[None, None], Some(0), top(1)), (Some(0), vec![], true));
    }
}
