//! One command and its answer.

use super::bson::{Build, docs, elems, get};
use super::wire::{HEAD, Msg, length, message, request};
use crate::mysql::backend::{Exec, Want};
use crate::mysql::wire::Conn;
use crate::topology::Busy;
use anyhow::{Context, Result, anyhow, bail, ensure};
use bytes::{Bytes, BytesMut};
use std::time::Instant;

/// Longer answers are passed on while they arrive, unless they are to be kept.
const WHOLE: usize = 64 << 10;

/// What is interesting in the body of an answer.
#[derive(Debug, Default, PartialEq)]
pub struct Said {
    pub error: Option<u32>,
    pub cursor: i64,
    /// Where the number of the cursor is in the document.
    pub cursor_at: usize,
    /// Documents in this part.
    pub count: u64,
    /// Parts of the result are missing: some shards did not answer.
    pub partial: bool,
}

pub fn said(doc: &[u8]) -> Said {
    let mut s = Said::default();
    let (mut ok, mut code) = (false, 0);
    let at = |v: &[u8]| v.as_ptr() as usize - doc.as_ptr() as usize;
    for e in elems(doc) {
        match e.key {
            b"ok" => ok = e.yes(),
            b"code" => code = e.int().unwrap_or(0) as u32,
            b"cursor" => {
                for c in elems(e.doc().unwrap_or(&[])) {
                    match c.key {
                        b"id" if c.t == super::bson::INT64 => {
                            (s.cursor, s.cursor_at) = (c.int().unwrap_or(0), at(c.val))
                        }
                        b"firstBatch" | b"nextBatch" => s.count = elems(c.array().unwrap_or(&[])).count() as u64,
                        b"partialResultsReturned" => s.partial = c.yes(),
                        _ => {}
                    }
                }
            }
            _ => {}
        }
    }
    s.error = (!ok).then_some(code.max(1));
    s
}

/// The answer without what is only right now: times of the cluster.
pub fn lasting(doc: &[u8]) -> Vec<u8> {
    let b = elems(doc).filter(|e| !matches!(e.key, b"$clusterTime" | b"operationTime"));
    b.fold(Build::default(), |b, e| b.raw(e.raw)).end()
}

/// For a hash that says whether a result has changed.
fn hash(doc: &[u8]) -> u64 {
    let first = get(doc, "cursor").and_then(|c| get(c.doc()?, "firstBatch")).map(|b| b.raw);
    xxhash_rust::xxh3::xxh3_64(first.unwrap_or(&lasting(doc)))
}

/// The body of an answer that is there as a whole.
fn body(b: &[u8]) -> Option<&[u8]> {
    docs(b.get(HEAD + 5..)?).next()
}

/// Send a command and pass the answer to the client. `change`: look at the answer, and change it, before the client
/// gets it; not called for long answers that nobody wants to keep.
pub async fn exchange(
    back: &mut Conn,
    client: &mut Conn,
    command: &[u8],
    mut want: Want<'_>,
    change: impl FnOnce(&mut BytesMut, &mut Exec),
) -> Result<Exec> {
    let busy = back.server.clone().map(Busy::new);
    let running = || busy.as_ref().map_or(0.0, |b| b.all());
    let before = running();
    let t0 = Instant::now();
    back.send(command).await.context("server connection lost")?;
    let (mut watch, mut lost) = (true, false);
    let n = loop {
        if let Some(n) = length(&back.rbuf)? {
            if n <= back.rbuf.len() || n > WHOLE && back.rbuf.len() > HEAD {
                break n;
            }
        }
        tokio::select! {
            biased;
            r = back.fill() => ensure!(r? > 0, "server connection lost"),
            // Closing the connection to the server makes it stop, as it does without a proxy. But others may be waiting
            // for this result.
            r = client.fill(), if watch => {
                watch = false;
                if !matches!(r, Ok(n) if n > 0) {
                    lost = true;
                    ensure!(want.keep > 0, "client connection lost");
                }
            }
        }
    };
    let mut x = Exec {
        status: None,
        warnings: 0,
        told: None,
        result_sets: 1,
        error: None,
        stmt: None,
        status_at: vec![],
        wire: None,
        hash: 0,
        bytes: n as u64,
        us: 0,
        load: 0.0,
        behind_ms: 0,
        client_lost: false,
        unexplained: false,
        unfinished: false,
    };
    let keep = want.keep > 0 && n <= want.keep + HEAD + 200;
    if want.keep > 0 && !keep {
        want.too_large.take().into_iter().for_each(|f| f());
        ensure!(!lost, "client connection lost");
    }
    if keep || n <= WHOLE {
        while back.rbuf.len() < n {
            ensure!(back.fill().await.context("server connection lost")? > 0, "server connection lost");
        }
        x.us = t0.elapsed().as_micros() as u64;
        want.finished.iter().for_each(|f| f());
        let mut b = back.rbuf.split_to(n);
        let doc = body(&b).ok_or_else(|| anyhow!("malformed answer of the server"))?;
        let s = said(doc);
        x.error = s.error;
        if want.hash {
            x.hash = hash(doc);
        }
        if keep && !s.partial {
            x.wire = Some(lasting(doc).into());
        }
        change(&mut b, &mut x);
        if !lost {
            lost = client.send(&b).await.is_err();
            ensure!(!lost || keep, "client connection lost");
        }
    } else {
        // A long answer is never an error.
        let mut rest = n;
        loop {
            let part = back.rbuf.split_to(back.rbuf.len().min(rest));
            rest -= part.len();
            if rest == 0 {
                x.us = t0.elapsed().as_micros() as u64;
                want.finished.iter().for_each(|f| f());
            }
            client.send(&part).await.context("client connection lost")?;
            if rest == 0 {
                break;
            }
            ensure!(back.fill().await.context("server connection lost")? > 0, "server connection lost");
        }
    }
    (x.load, x.client_lost) = ((before + running()) / 2.0, lost);
    Ok(x)
}

/// A command of our own. An error of the server is one here, too.
pub async fn ask(back: &mut Conn, body: &[u8]) -> Result<Bytes> {
    back.send(&request(1, body)).await.context("server connection lost")?;
    let m = message(back).await?.context("server connection lost")?;
    let m = Msg::parse(m).map_err(|e| anyhow!(e))?;
    if let Some(code) = said(&m.body).error {
        bail!("{} (code {code})", m.get("errmsg").and_then(|e| e.str()).unwrap_or("error"));
    }
    Ok(m.body)
}

/// Run a command of ours with all parts of its result. `each` gets every answer, and says whether to go on.
/// Returns the number of bytes, and the time.
pub async fn parts(
    back: &mut Conn,
    command: &[u8],
    limit_ms: u64,
    mut each: impl FnMut(&[u8], &Said) -> bool,
) -> Result<(u64, u64)> {
    let t0 = Instant::now();
    let b = elems(command).fold(Build::default(), |b, e| b.raw(e.raw));
    let b = if limit_ms > 0 { b.long("maxTimeMS", limit_ms as i64) } else { b };
    let (db, coll) = (get(command, "$db"), elems(command).next());
    let size = get(command, "batchSize").or_else(|| get(get(command, "cursor")?.doc()?, "batchSize"));
    let (mut cmd, mut bytes) = (b.end(), 0);
    loop {
        back.send(&request(1, &cmd)).await.context("server connection lost")?;
        let m = message(back).await?.context("server connection lost")?;
        bytes += m.len() as u64;
        let m = Msg::parse(m).map_err(|e| anyhow!(e))?;
        let s = said(&m.body);
        let more = each(&m.body, &s);
        if s.cursor == 0 || s.error.is_some() {
            break;
        }
        let (Some(db), Some(coll)) = (db, coll.and_then(|c| c.str())) else { bail!("bad command") };
        if !more {
            let kill = Build::default().str("killCursors", coll).array("cursors", [s.cursor].into_iter());
            ask(back, &kill.raw(db.raw).end()).await?;
            break;
        }
        let next = Build::default().long("getMore", s.cursor).str("collection", coll).raw(db.raw);
        // 0 is allowed only at the start.
        cmd = match size.filter(|s| s.yes()) {
            Some(n) => next.raw(n.raw),
            None => next,
        }
        .end();
    }
    Ok((bytes, t0.elapsed().as_micros() as u64))
}

/// Run a stored command again.
pub async fn rerun(back: &mut Conn, command: &[u8], max: usize, limit_ms: u64) -> Result<Exec> {
    let busy = back.server.clone().map(Busy::new);
    let (mut all, mut complete, mut x) = (vec![], true, Exec { result_sets: 1, ..Default::default() });
    let (_, us) = parts(back, command, limit_ms, |doc, s| {
        if all.is_empty() {
            x.hash = hash(doc);
        }
        all.extend(lasting(doc));
        complete &= !s.partial && all.len() <= max;
        x.error = x.error.or(s.error);
        complete
    })
    .await?;
    (x.bytes, x.us, x.load) = (all.len() as u64, us, busy.map_or(0.0, |b| b.all()));
    x.wire = complete.then(|| all.into());
    Ok(x)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn answers() {
        let c = Build::default().doc("firstBatch", &[5, 0, 0, 0, 0]).long("id", 77).str("ns", "a.b").end();
        let d = Build::default().doc("cursor", &c).double("ok", 1.0).long("operationTime", 5).end();
        let s = said(&d);
        assert_eq!((s.error, s.cursor), (None, 77));
        assert_eq!(d[s.cursor_at..s.cursor_at + 8], 77i64.to_le_bytes());
        assert!(get(&lasting(&d), "operationTime").is_none() && get(&lasting(&d), "ok").is_some());
        assert_eq!(said(&crate::mongo::wire::failure(50, "MaxTimeMSExpired", "x")).error, Some(50));
    }
}
