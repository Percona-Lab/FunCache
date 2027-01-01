//! Requests to the server and their responses.

use super::wire::{Startup, build, field, message};
use crate::cache::{Cmd, Spec};
use crate::mysql::backend::{Exec, Want};
use crate::mysql::wire::{Conn, status};
use crate::topology::Busy;
use anyhow::{Context, Result, bail, ensure};
use bytes::{BufMut, Bytes, BytesMut};
use std::collections::HashMap;
use std::time::Instant;
use tokio::io::AsyncWriteExt;

/// Statements and portals of our own in sessions of clients. They exist only for a moment.
const OURS: &[u8] = b"_funcache\0";

/// An error code of five characters as a number, which all have a different one.
pub fn number(code: &str) -> u32 {
    code.bytes().take(5).fold(0, |n, c| n * 36 + (c as char).to_digit(36).unwrap_or(0))
}
/// The code again, for messages.
pub fn code(mut n: u32) -> String {
    let mut out = [0; 5];
    for c in out.iter_mut().rev() {
        *c = char::from_digit(n % 36, 36).unwrap_or('?').to_ascii_uppercase() as u8;
        n /= 36;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// What else a response says.
#[derive(Default)]
pub struct Seen {
    /// Statements that were prepared, and that were executed, without an error.
    pub parsed: usize,
    pub completed: usize,
    /// State of the transaction afterwards.
    pub state: u8,
    pub parameters: Vec<(String, String)>,
    /// The server waits for data, or both sides send some: what follows has to be passed on in both directions.
    pub copy: bool,
    /// Of the first error.
    pub message: String,
}

/// Follows a response until ReadyForQuery.
#[derive(Default)]
struct Follow {
    head: [u8; 5],
    have: usize,
    skip: usize,
    /// Content of the current message, for some kinds.
    text: Vec<u8>,
    first: u8,
    done: bool,
    error: Option<u32>,
    /// Something came that belongs to this session only.
    other: bool,
    seen: Seen,
}

impl Follow {
    /// Returns how much of `b` belongs to the response.
    fn scan(&mut self, b: &[u8]) -> usize {
        let mut at = 0;
        while at < b.len() && !self.done && !self.seen.copy {
            if self.have < 5 {
                let n = (5 - self.have).min(b.len() - at);
                self.head[self.have..self.have + n].copy_from_slice(&b[at..at + n]);
                (self.have, at) = (self.have + n, at + n);
                if self.have < 5 {
                    break;
                }
                self.skip = (u32::from_be_bytes(self.head[1..].try_into().unwrap()) as usize).saturating_sub(4);
                self.text.clear();
                if self.first == 0 {
                    self.first = self.head[0];
                }
            }
            let n = self.skip.min(b.len() - at);
            if matches!(self.head[0], b'E' | b'S' | b'Z') && self.text.len() < 64 << 10 {
                self.text.extend_from_slice(&b[at..at + n]);
            }
            (self.skip, at) = (self.skip - n, at + n);
            if self.skip == 0 {
                self.have = 0;
                self.message();
            }
        }
        at
    }
    fn message(&mut self) {
        match self.head[0] {
            b'1' => self.seen.parsed += 1,
            // CommandComplete, EmptyQueryResponse, PortalSuspended
            b'C' | b'I' | b's' => self.seen.completed += 1,
            b'E' if self.error.is_none() => {
                self.error = Some(number(&field(&self.text, b'C')));
                self.seen.message = field(&self.text, b'M');
            }
            b'S' => {
                let mut w = self.text.split(|b| *b == 0).map(|w| String::from_utf8_lossy(w).into_owned());
                if let (Some(k), Some(v)) = (w.next(), w.next()) {
                    self.seen.parameters.push((k, v));
                }
                self.other = true;
            }
            b'N' | b'A' => self.other = true,
            b'G' | b'W' => self.seen.copy = true,
            b'Z' => {
                self.seen.state = self.text.first().copied().unwrap_or(b'I');
                self.done = true;
            }
            _ => {}
        }
    }
}

/// Send a request that ends with one ReadyForQuery, and pass the response to the client while it arrives. A copy that
/// is kept has no ParseComplete at the start and no ReadyForQuery. See `crate::mysql::backend::exchange`.
pub async fn exchange(
    back: &mut Conn,
    mut client: Option<&mut Conn>,
    request: &[u8],
    mut want: Want<'_>,
) -> Result<(Exec, Seen)> {
    let busy = back.server.clone().map(Busy::new);
    let running = || busy.as_ref().map_or(0.0, |b| b.all());
    let before = running();
    let t0 = Instant::now();
    let mut us = 0;
    back.send(request).await.context("server connection lost")?;
    let mut f = Follow::default();
    let mut keep = want.keep > 0;
    let mut held = crate::memory::Collecting::default();
    let mut out = BytesMut::new();
    let (mut sent, mut bytes, mut lost) = (0, 0, false);
    let mut hash = xxhash_rust::xxh3::Xxh3::new();
    loop {
        let n = f.scan(&back.rbuf);
        let end = f.done || f.seen.copy;
        if end {
            us = t0.elapsed().as_micros() as u64;
            want.finished.iter().for_each(|f| f());
        }
        if n > 0 {
            let chunk = back.rbuf.split_to(n);
            if bytes == 0 {
                want.answers.iter().for_each(|f| f());
            }
            bytes += n as u64;
            if want.hash {
                hash.update(&chunk);
            }
            if keep {
                if out.is_empty() {
                    out = chunk
                } else {
                    out.extend_from_slice(&chunk)
                }
                if out.len() > want.keep || !held.grow(out.len()) {
                    (keep, held) = (false, Default::default());
                    if let Some(f) = want.too_large.take() {
                        f();
                    }
                }
            } else {
                (out, sent) = (chunk, 0);
            }
        }
        if !keep || end {
            if sent < out.len() && !lost {
                if let Some(c) = client.as_deref_mut() {
                    if let Err(e) = c.send(&out[sent..]).await {
                        if !(keep && end) {
                            return Err(e).context("client connection lost");
                        }
                        lost = true;
                    }
                }
                sent = out.len();
            } else if lost && !keep {
                bail!("client connection lost");
            }
            if !keep {
                out.clear();
                sent = 0;
            }
        }
        if end {
            break;
        }
        let read = match client.as_deref_mut() {
            Some(c) if keep && sent < out.len() && !lost => {
                tokio::select! {
                    r = back.fill() => r,
                    w = c.io.write(&out[sent..]) => {
                        match w {
                            Ok(n) if n > 0 => sent += n,
                            _ => lost = true,
                        }
                        continue;
                    }
                }
            }
            _ => back.fill().await,
        };
        if !matches!(read, Ok(n) if n > 0) {
            // It may have said why.
            if let Some(c) = client.filter(|_| sent < out.len()) {
                let _ = c.send(&out[sent..]).await;
            }
            read.context("server connection lost")?;
            bail!("server connection lost");
        }
    }
    // An error in Parse can't be told to somebody whose statement exists.
    let useful = keep && f.done && !(f.first == b'E' && request.first() == Some(&b'P'));
    let wire = useful.then(|| {
        let b = out.freeze();
        b.slice(if f.first == b'1' { 5 } else { 0 }..b.len() - 6)
    });
    let x = Exec {
        status: f.other.then_some(status::SESSION_CHANGED),
        warnings: 0,
        told: None,
        result_sets: f.seen.completed as u32,
        error: f.error,
        stmt: None,
        status_at: vec![],
        wire,
        hash: if want.hash { hash.digest() } else { 0 },
        bytes,
        us,
        load: (before + running()) / 2.0,
        behind_ms: 0,
        client_lost: lost,
        unexplained: false,
        unfinished: false,
    };
    Ok((x, f.seen))
}

/// Parse and Describe with Flush instead of Sync at the end, as some drivers prepare statements. The server gets a Sync:
/// nothing has been done that could be committed, and so it does not wait in the middle of a transaction while the
/// query itself may be answered from the cache. The client does not see its answer. The error is that of the server.
pub async fn prepare(back: &mut Conn, client: &mut Conn, request: &[u8]) -> Result<(Option<u32>, Seen)> {
    back.send(&[request, SYNC].concat()).await.context("server connection lost")?;
    let mut f = Follow::default();
    let mut out = BytesMut::new();
    while !f.done {
        ensure!(back.fill().await? > 0, "server connection lost");
        let n = f.scan(&back.rbuf);
        out.extend_from_slice(&back.rbuf.split_to(n));
    }
    client.send(&out[..out.len() - 6]).await?;
    Ok((f.error, f.seen))
}

/// The messages in a part of a response.
pub fn messages(mut b: &[u8]) -> impl Iterator<Item = (u8, &[u8])> {
    std::iter::from_fn(move || {
        let n = u32::from_be_bytes(b.get(1..5)?.try_into().unwrap()) as usize + 1;
        let (m, rest) = b.split_at_checked(n.max(5))?;
        b = rest;
        Some((m[0], &m[5..]))
    })
}

fn text_rows(wire: &[u8]) -> Result<Vec<Vec<Option<String>>>> {
    let row = |mut b: &[u8]| -> Option<Vec<Option<String>>> {
        let n = u16::from_be_bytes(b.get(..2)?.try_into().unwrap());
        b = &b[2..];
        let mut out = vec![];
        for _ in 0..n {
            let n = i32::from_be_bytes(b.get(..4)?.try_into().unwrap());
            b = &b[4..];
            out.push(if n < 0 {
                None
            } else {
                let v = b.get(..n as usize)?;
                b = &b[n as usize..];
                Some(String::from_utf8_lossy(v).into_owned())
            });
        }
        Some(out)
    };
    messages(wire).filter(|m| m.0 == b'D').map(|m| row(m.1).context("bad row")).collect()
}

const SYNC: &[u8] = b"S\0\0\0\x04";

fn put(b: &mut BytesMut, kind: u8, parts: &[&[u8]]) {
    b.put_u8(kind);
    b.put_u32(parts.iter().map(|p| p.len()).sum::<usize>() as u32 + 4);
    parts.iter().for_each(|p| b.put_slice(p));
}
fn close_ours(b: &mut BytesMut) {
    put(b, b'C', &[b"S", OURS]);
    b.put_slice(SYNC);
}

/// A question of our own in the session of a client, which leaves its unnamed statement alone. The error is that of
/// the server.
pub async fn ask(c: &mut Conn, sql: &str) -> Result<Result<Vec<Vec<Option<String>>>, String>> {
    let mut b = BytesMut::new();
    put(&mut b, b'P', &[OURS, sql.as_bytes(), &[0, 0, 0]]);
    put(&mut b, b'B', &[OURS, OURS, &[0; 6]]);
    put(&mut b, b'E', &[OURS, &[0; 4]]);
    put(&mut b, b'C', &[b"P", OURS]);
    close_ours(&mut b);
    let (x, _) = exchange(c, None, &b, Want { keep: 1 << 20, ..Default::default() }).await?;
    if let Some(e) = x.error {
        return Ok(Err(code(e)));
    }
    Ok(Ok(text_rows(&x.wire.context("answer too large")?)?))
}

pub type Row = HashMap<String, Option<String>>;

/// Rows of a query on a connection of our own.
pub async fn rows(c: &mut Conn, sql: &str) -> Result<Vec<Row>> {
    let (x, _) = exchange(
        c,
        None,
        &build(b'Q', &[sql.as_bytes(), b"\0"].concat()),
        Want { keep: 256 << 20, ..Default::default() },
    )
    .await?;
    let wire = x.wire.context("answer too large")?;
    if let Some(e) = messages(&wire).find(|m| m.0 == b'E') {
        bail!("{}", field(e.1, b'M'));
    }
    let mut names = vec![];
    if let Some((_, mut b)) = messages(&wire).find(|m| m.0 == b'T') {
        b = b.get(2..).context("bad answer")?;
        while let Some(end) = b.iter().position(|c| *c == 0) {
            names.push(String::from_utf8_lossy(&b[..end]).to_lowercase());
            b = b.get(end + 19..).context("bad column")?;
        }
    }
    Ok(text_rows(&wire)?.into_iter().map(|r| names.iter().cloned().zip(r).collect()).collect())
}

/// The parts of Bind, Describe, Execute and Close that decide what is returned; the statement has no name in it.
#[derive(Clone, Debug, PartialEq)]
pub struct Run {
    /// Types of the parameters, as given with Parse: their number and the types.
    pub types: Bytes,
    /// The messages in their order: B, D = describe the portal, d = the statement, E, C = close the portal.
    pub shape: Vec<u8>,
    /// Bind, after the names.
    pub bind: Bytes,
    pub max_rows: [u8; 4],
}
impl Run {
    pub fn encode(&self) -> Bytes {
        let mut b = BytesMut::new();
        for p in [&self.types[..], &self.shape, &self.max_rows, &self.bind] {
            b.put_u32(p.len() as u32);
            b.put_slice(p);
        }
        b.freeze()
    }
    pub fn decode(b: &Bytes) -> Option<Self> {
        let mut at = 0;
        let mut next = || {
            let n = u32::from_be_bytes(b.get(at..at + 4)?.try_into().unwrap()) as usize;
            let p = (at + 4 + n <= b.len()).then(|| b.slice(at + 4..at + 4 + n))?;
            at += 4 + n;
            Some(p)
        };
        Some(Run { types: next()?, shape: next()?.to_vec(), max_rows: next()?[..].try_into().ok()?, bind: next()? })
    }
}

/// Run a cached query again in a session whose state fits.
pub async fn rerun(c: &mut Conn, cmd: &Cmd, max: usize) -> Result<Exec> {
    let want = Want { keep: max, hash: true, ..Default::default() };
    let (sql, exec) = match cmd {
        Cmd::Query(q) => return Ok(exchange(c, None, &build(b'Q', &[q, &b"\0"[..]].concat()), want).await?.0),
        Cmd::Stmt { sql, exec } => (sql, exec),
    };
    let r = Run::decode(exec).context("bad description of a query")?;
    let mut b = BytesMut::with_capacity(sql.len() + exec.len() + 100);
    put(&mut b, b'P', &[OURS, sql, b"\0", &r.types]);
    for k in &r.shape {
        match k {
            b'B' => put(&mut b, b'B', &[b"\0", OURS, &r.bind]),
            b'D' => put(&mut b, b'D', &[b"P\0"]),
            b'd' => put(&mut b, b'D', &[b"S", OURS]),
            b'E' => put(&mut b, b'E', &[b"\0", &r.max_rows]),
            _ => put(&mut b, b'C', &[b"P\0"]),
        }
    }
    close_ours(&mut b);
    let mut x = exchange(c, None, &b, want).await?.0;
    // Without the answer to our Close.
    x.wire = x.wire.filter(|w| x.error.is_none() && w.len() >= 5).map(|w| w.slice(..w.len() - 5));
    if x.error.is_some() {
        // The statement stays after an error, as the rest up to Sync is ignored.
        let mut b = BytesMut::new();
        close_ours(&mut b);
        exchange(c, None, &b, Want::default()).await?;
    }
    Ok(x)
}

/// Run a statement with this name, which is prepared first if its text is given.
pub fn execute(r: &Run, name: &[u8], sql: Option<&Bytes>) -> BytesMut {
    let mut b = BytesMut::with_capacity(sql.map_or(0, |s| s.len()) + r.bind.len() + 100);
    if let Some(sql) = sql {
        put(&mut b, b'P', &[name, b"\0", sql, b"\0", &r.types]);
    }
    for k in &r.shape {
        match k {
            b'B' => put(&mut b, b'B', &[b"\0", name, b"\0", &r.bind]),
            b'D' => put(&mut b, b'D', &[b"P\0"]),
            b'd' => put(&mut b, b'D', &[b"S", name, b"\0"]),
            b'E' => put(&mut b, b'E', &[b"\0", &r.max_rows]),
            _ => put(&mut b, b'C', &[b"P\0"]),
        }
    }
    b.put_slice(SYNC);
    b
}
pub fn close_statements(names: &[Bytes]) -> BytesMut {
    let mut b = BytesMut::new();
    names.iter().for_each(|n| put(&mut b, b'C', &[b"S", n, b"\0"]));
    b.put_slice(SYNC);
    b
}

/// Bring a session of our own into the state that a query was cached with.
pub async fn replay(c: &mut Conn, spec: &Spec, fresh: bool) -> Result<()> {
    let first = if fresh { None } else { Some("discard all".to_string()) };
    for q in first.iter().chain(&spec.ctx.set_log) {
        rows(c, q).await.with_context(|| format!("from {q:?}"))?;
    }
    Ok(())
}

/// Read messages until the server is ready. Returns its parameters.
pub async fn ready(c: &mut Conn) -> Result<Vec<(String, String)>> {
    let mut f = Follow::default();
    loop {
        let m = message(c).await?.context("the server closed the connection during login")?;
        f.scan(&m);
        ensure!(m[0] != b'E', "{}", field(&m[5..], b'M'));
        if f.done {
            return Ok(f.seen.parameters);
        }
    }
}

pub fn startup(parameters: &[(&str, &str)]) -> Bytes {
    let mut b = BytesMut::new();
    b.put_u32(3 << 16);
    for (k, v) in parameters {
        for w in [k, v] {
            b.put_slice(w.as_bytes());
            b.put_u8(0);
        }
    }
    b.put_u8(0);
    let mut raw = BytesMut::new();
    raw.put_u32(b.len() as u32 + 4);
    raw.put_slice(&b);
    raw.freeze()
}

/// `-c name=value` and `--name=value`. None = something else, too.
fn options(s: &str) -> Option<Vec<(String, String)>> {
    let mut words = vec![];
    let (mut word, mut chars) = (None::<String>, s.chars());
    while let Some(c) = chars.next() {
        match c {
            '\\' => word.get_or_insert_default().extend(chars.next()),
            c if c.is_ascii_whitespace() => words.extend(word.take()),
            c => word.get_or_insert_default().push(c),
        }
    }
    words.extend(word);
    let (mut out, mut words) = (vec![], words.into_iter());
    while let Some(w) = words.next() {
        let set = match (w.strip_prefix("--"), w.strip_prefix("-c")) {
            (Some(x), _) => x.to_string(),
            (_, Some("")) => words.next()?,
            (_, Some(x)) => x.to_string(),
            _ => return None,
        };
        let (k, v) = set.split_once('=')?;
        out.push((k.trim().replace('-', "_").to_lowercase(), v.to_string()));
    }
    Some(out)
}

/// Settings that a client has made with its login, as statements. None = some can't be repeated like that.
pub fn settings(s: &Startup) -> Option<Vec<(String, String)>> {
    let mut out = vec![];
    for (k, v) in &s.parameters {
        match k.as_str() {
            "user" | "database" | "application_name" => {}
            "options" if v.trim().is_empty() => {}
            "options" => out.extend(options(v)?),
            "replication" => return None,
            k if k.starts_with("_pq_.") => {}
            k => out.push((k.to_lowercase(), v.clone())),
        }
    }
    Some(out)
}
pub fn set(name: &str, value: &str) -> String {
    let n: Vec<_> = name.split('.').map(|p| format!("\"{}\"", p.replace('"', "\"\""))).collect();
    let v = if name == "search_path" { value.to_string() } else { format!("'{}'", value.replace('\'', "''")) };
    format!("SET {} = {v}", n.join("."))
}

#[cfg(test)]
mod tests {
    use super::super::wire::fatal;
    use super::*;

    #[test]
    fn codes() {
        assert_eq!(["57014", "00000", "ZZZZZ", "P0001"].map(|c| code(number(c))), ["57014", "00000", "ZZZZZ", "P0001"]);
        assert_ne!(number("57014"), number("57P01"));
    }

    #[test]
    fn options_of_a_login() {
        let o =
            |s: &str| options(s).map(|v| v.into_iter().map(|(k, v)| format!("{k}:{v}")).collect::<Vec<_>>().join("|"));
        assert_eq!(
            o("-c a.b=ttl=30s  -cwork_mem=4MB --search-path=x").as_deref(),
            Some("a.b:ttl=30s|work_mem:4MB|search_path:x")
        );
        assert_eq!(
            o(r"-c sqlcache.hint=ttl=3s,\ prefetch=off -c x=").as_deref(),
            Some("sqlcache.hint:ttl=3s, prefetch=off|x:")
        );
        assert_eq!([o("-e"), o("-c"), o("-c a"), o("-B 5"), o("-c a=1 -d 2")], [None, None, None, None, None]);
    }

    #[test]
    fn responses_in_pieces() {
        let parts = [build(b'1', b""), build(b'2', b""), build(b'D', &[0; 700]), build(b'C', b"SELECT 1\0")];
        let all = [&parts.concat()[..], &build(b'S', b"a\0b\0"), &build(b'Z', b"T"), &build(b'N', b"later")].concat();
        for n in 1..40 {
            let (mut f, mut used) = (Follow::default(), 0);
            for c in all.chunks(n) {
                let k = f.scan(c);
                used += k;
                if k < c.len() {
                    break;
                }
            }
            assert!(f.done && f.other && f.error.is_none());
            assert_eq!((used, f.seen.parsed, f.seen.completed, f.seen.state), (all.len() - 10, 1, 1, b'T'));
            assert_eq!(f.seen.parameters, [("a".to_string(), "b".to_string())]);
        }
        let mut f = Follow::default();
        f.scan(&fatal("42P01", "no"));
        assert_eq!((f.error, f.done), (Some(number("42P01")), false));
    }

    #[test]
    fn descriptions() {
        let r = Run {
            types: Bytes::from_static(&[0, 0]),
            shape: b"BDEC".to_vec(),
            bind: Bytes::from_static(b"xyz"),
            max_rows: [0; 4],
        };
        assert_eq!(Run::decode(&r.encode()), Some(r));
        assert_eq!(set("search_path", "\"$user\", a"), "SET \"search_path\" = \"$user\", a");
        assert_eq!(set("app.x", "it's"), "SET \"app\".\"x\" = 'it''s'");
    }
}
