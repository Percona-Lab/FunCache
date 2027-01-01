//! Warnings of results from the cache. The server only knows those of the last statement that it ran itself.

use super::backend::{BackConn, Exec, Want, exchange, parse_rows};
use super::wire::{Expect, cap, frame};
use crate::cache::{Cmd, Entry, Key, Spec, set_status};
use anyhow::Result;
use bytes::Bytes;
use quick_cache::{Weighter, sync::Cache};
use std::sync::Arc;

/// Warnings that only depend on the data, the query and the settings of the session, so they are the same next time.
/// Others could say that this result is not complete, such as 1931 for LIMIT ROWS EXAMINED in MariaDB.
const REPEATABLE: &[u16] = &[
    1064, // a hint for the optimizer that it does not understand; as an error, nothing would be cached
    1260, // cut by GROUP_CONCAT
    1264, 1265, 1292, 1300, 1365, 1366, 1406, 1411, 1441, 1918, 3156, // values that do not fit
    1276, // a column of an outer query
    1287, 1681, 3719, 3778, // deprecated
    1301, // longer than max_allowed_packet
    3126, 3127, 3128, // hints for the optimizer without effect
    3170, // too many ranges for the optimizer, which then reads more
    4035, 4036, 4037, 4038, 4039, 4040, 4042, 4043, 4044, // JSON in MariaDB
];
/// Longer lists are not kept, nor results with them.
const MAX_LIST: usize = 256 << 10;

/// The server's answer to SHOW WARNINGS after the query.
#[derive(Clone, Debug)]
pub struct Told {
    /// When the query of the result started.
    pub created: u64,
    wire: Bytes,
    status_at: Vec<u32>,
}
impl Told {
    pub fn of(self, created: u64) -> Self {
        Told { created, ..self }
    }
    pub fn wire_for(&self, status: u16) -> Bytes {
        let mut w = self.wire.to_vec();
        for at in &self.status_at {
            set_status(&mut w, *at as usize, status);
        }
        w.into()
    }
}

#[derive(Clone)]
pub struct Weight;
impl Weighter<Key, Arc<Told>> for Weight {
    fn weight(&self, _: &Key, t: &Arc<Told>) -> u64 {
        t.wire.len() as u64 + 200
    }
}
/// The lists that belong to results in the local cache. If one is missing, the query runs again when a client asks.
pub type Lists = Cache<Key, Arc<Told>, Weight>;
pub fn lists(local_size: u64) -> Lists {
    let room = (local_size / 64).clamp(MAX_LIST as u64, 16 << 20);
    Cache::with_weighter((room / 500) as usize, room, Weight)
}

/// After a query with warnings: what are they? Without an answer, the result is not stored.
/// The server keeps its list, so a client can still ask for it.
pub async fn learn(b: &mut BackConn, x: &mut Exec) -> Result<()> {
    if x.warnings == 0 || x.error.is_some() || x.result_sets != 1 || x.wire.is_none() {
        return Ok(());
    }
    let want = Want { keep: MAX_LIST, ..Default::default() };
    let a = exchange(&mut b.c, None, &frame(0, b"\x03SHOW WARNINGS"), Expect::Result, b.caps, want).await?;
    let Some(wire) = a.wire.filter(|_| a.error.is_none()) else { return Ok(()) };
    let codes: Vec<u16> = parse_rows(&wire)?.iter().filter_map(|r| r.get("code")?.as_ref()?.parse().ok()).collect();
    // The server counts more than it lists: max_error_count.
    if codes.len() == x.warnings as usize && codes.iter().all(|c| REPEATABLE.contains(c)) {
        x.told = Some(Told { created: 0, wire: Bytes::copy_from_slice(&wire), status_at: a.status_at });
    }
    Ok(())
}

/// How many warnings does this response speak of? `status_at` is the place of its last server status.
pub fn count(wire: &[u8], status_at: Option<u32>, caps: u32) -> u16 {
    // In an OK packet, the number comes after the status, in an EOF packet before.
    let at = status_at
        .map(|a| a as usize)
        .and_then(|a| if caps & cap::DEPRECATE_EOF != 0 { Some(a + 2) } else { a.checked_sub(2) });
    at.and_then(|a| wire.get(a..a + 2)).map_or(0, |b| u16::from_le_bytes([b[0], b[1]]))
}

/// What the client thinks that the server did last.
#[derive(Default)]
pub enum Last {
    /// That is right.
    #[default]
    Real,
    /// A query without warnings, answered from the cache.
    Clean,
    Warned(Box<Warned>),
}
pub struct Warned {
    pub key: Key,
    pub created: u64,
    pub spec: Arc<Spec>,
    pub cmd: Cmd,
}
impl Last {
    pub fn of(e: &Entry) -> Self {
        if !e.warned() {
            return Last::Clean;
        }
        Last::Warned(Box::new(Warned { key: e.key, created: e.s.created, spec: e.spec.clone(), cmd: e.cmd() }))
    }
    pub fn real(&self) -> bool {
        matches!(self, Last::Real)
    }
}

/// Does a statement ask about the one before? `text`: of its pattern.
pub fn asks(text: &str) -> bool {
    let has = |w: &[&str]| {
        let t = text.as_bytes();
        w.iter().any(|w| t.windows(w.len()).any(|x| x.eq_ignore_ascii_case(w.as_bytes())))
    };
    let first = text.trim_start().get(..4).unwrap_or("");
    has(&["warning_count", "error_count"])
        || ["show", "get "].iter().any(|w| first.eq_ignore_ascii_case(w)) && has(&["warnings", "errors", "diagnostics"])
}
/// Exactly SHOW WARNINGS.
pub fn plain(text: &str) -> bool {
    let mut w = text.trim_end_matches([';', ' ', '\n']).split_ascii_whitespace();
    let mut is = |s: &str| w.next().is_some_and(|w| w.eq_ignore_ascii_case(s));
    is("show") && is("warnings") && w.next().is_none()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn questions() {
        for s in [
            "SHOW WARNINGS",
            " show  warnings ;",
            "show count(*) warnings",
            "Show Errors",
            "GET DIAGNOSTICS @n = NUMBER",
            "select @@warning_count",
            "set @a=@@error_count",
        ] {
            assert!(asks(s), "{s}");
        }
        for s in ["select * from warnings", "insert into errors values (?)", "show tables", "set names utf8mb4"] {
            assert!(!asks(s), "{s}");
        }
        assert!(
            plain("show warnings;")
                && plain("SHOW WARNINGS")
                && !plain("show warnings limit 1")
                && !plain("show errors")
        );
    }
    #[test]
    fn counts() {
        // The end of a result: EOF with warnings and status, and OK with status and warnings.
        assert_eq!(count(&[5, 0, 0, 3, 0xfe, 7, 0, 2, 0], Some(7), 0), 7);
        assert_eq!(count(&[7, 0, 0, 3, 0xfe, 0, 0, 2, 0, 7, 0], Some(7), cap::DEPRECATE_EOF), 7);
        assert_eq!(count(b"", None, 0), 0);
    }
}
