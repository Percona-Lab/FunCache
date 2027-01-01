//! MySQL packets: framing, and a scanner that finds the end of a server response while it streams by.

use super::packed::{Method, Packed};
use crate::net::Sock;
use crate::topology::Server;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::task::{Context, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};

pub mod cap {
    pub const LONG_PASSWORD: u32 = 1;
    pub const LONG_FLAG: u32 = 1 << 2;
    pub const CONNECT_WITH_DB: u32 = 1 << 3;
    /// Compression with zlib.
    pub const COMPRESS: u32 = 1 << 5;
    pub const IGNORE_SPACE: u32 = 1 << 8;
    pub const PROTOCOL_41: u32 = 1 << 9;
    pub const SSL: u32 = 1 << 11;
    pub const SECURE_CONNECTION: u32 = 1 << 15;
    pub const PLUGIN_AUTH: u32 = 1 << 19;
    pub const CONNECT_ATTRS: u32 = 1 << 20;
    pub const PLUGIN_AUTH_LENENC: u32 = 1 << 21;
    pub const SESSION_TRACK: u32 = 1 << 23;
    pub const DEPRECATE_EOF: u32 = 1 << 24;
    pub const ZSTD: u32 = 1 << 26;
    /// Optional metadata and query attributes are not offered: they change the packets in ways that would make
    /// cached responses unusable for other clients. Compression is between two ends of one connection, and so
    /// does not depend on what the server can do.
    pub const OFFERED: u32 = LONG_PASSWORD
        | 1 << 1 // FOUND_ROWS
        | LONG_FLAG
        | CONNECT_WITH_DB
        | 1 << 4 // NO_SCHEMA
        | 1 << 6 // ODBC
        | 1 << 7 // LOCAL_FILES
        | IGNORE_SPACE
        | PROTOCOL_41
        | 1 << 10 // INTERACTIVE
        | 1 << 12 // IGNORE_SIGPIPE
        | 1 << 13 // TRANSACTIONS
        | 1 << 14
        | SECURE_CONNECTION
        | 1 << 16 // MULTI_STATEMENTS
        | 1 << 17 // MULTI_RESULTS
        | 1 << 18 // PS_MULTI_RESULTS
        | PLUGIN_AUTH
        | CONNECT_ATTRS
        | PLUGIN_AUTH_LENENC
        | 1 << 22 // CAN_HANDLE_EXPIRED_PASSWORDS
        | SESSION_TRACK
        | DEPRECATE_EOF
        | 1 << 28; // MULTI_FACTOR_AUTHENTICATION
    /// Flags that influence the content of a response. SESSION_TRACK adds something only when a statement has
    /// changed the session; such responses are not stored.
    pub const IN_KEY: u32 = LONG_FLAG | IGNORE_SPACE | DEPRECATE_EOF;
}

pub mod status {
    pub const IN_TRANS: u16 = 0x0001;
    pub const AUTOCOMMIT: u16 = 0x0002;
    pub const MORE_RESULTS: u16 = 0x0008;
    pub const CURSOR_EXISTS: u16 = 0x0040;
    pub const NO_BACKSLASH_ESCAPES: u16 = 0x0200;
    /// Followed by what has changed.
    pub const SESSION_CHANGED: u16 = 0x4000;
}

pub enum Io {
    Plain(Sock),
    Client(Box<tokio_rustls::client::TlsStream<Sock>>),
    Server(Box<tokio_rustls::server::TlsStream<Sock>>),
    /// Compressed, with one of the others below.
    Packed(Box<Packed>),
    /// Placeholder while a connection is being upgraded to TLS.
    Gone,
}

macro_rules! each {
    ($self:ident, $s:ident => $e:expr, $gone:expr) => {
        match $self.get_mut() {
            Io::Plain($s) => $e,
            Io::Client($s) => $e,
            Io::Server($s) => $e,
            Io::Packed($s) => $e,
            Io::Gone => $gone,
        }
    };
}
fn gone<T>() -> Poll<io::Result<T>> {
    Poll::Ready(Err(io::ErrorKind::NotConnected.into()))
}
impl AsyncRead for Io {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_read(cx, b), gone())
    }
}
impl AsyncWrite for Io {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        each!(self, s => Pin::new(s).poll_write(cx, b), gone())
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_flush(cx), gone())
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        each!(self, s => Pin::new(s).poll_shutdown(cx), gone())
    }
}

pub struct Conn {
    pub io: Io,
    pub rbuf: BytesMut,
    /// How much to read at once: follows the amount that arrives.
    chunk: usize,
    /// The database server at the other end; none for clients.
    pub server: Option<Arc<Server>>,
}

const CHUNK_MIN: usize = 4 << 10;
const CHUNK_MAX: usize = 256 << 10;

const MAX_COMMAND: usize = 1 << 30;

impl Conn {
    pub fn new(s: Sock) -> Self {
        s.no_delay();
        Conn { io: Io::Plain(s), rbuf: BytesMut::new(), chunk: CHUNK_MIN, server: None }
    }
    fn sock(&self) -> Option<&Sock> {
        match self.base() {
            Io::Plain(s) => Some(s),
            Io::Client(s) => Some(s.get_ref().0),
            Io::Server(s) => Some(s.get_ref().0),
            Io::Packed(_) | Io::Gone => None,
        }
    }
    /// Without compression.
    fn base(&self) -> &Io {
        if let Io::Packed(p) = &self.io { p.inner() } else { &self.io }
    }
    /// Use compression from now on.
    pub fn compress(&mut self, m: Method) {
        self.io = Io::Packed(Box::new(Packed::new(std::mem::replace(&mut self.io, Io::Gone), m)));
    }
    /// Has nothing arrived? What healthy idle connections say.
    pub fn quiet(&self) -> bool {
        let nothing = if let Io::Packed(p) = &self.io { p.is_empty() } else { true };
        nothing && self.rbuf.is_empty() && self.sock().is_some_and(Sock::quiet)
    }
    pub fn is_unix(&self) -> bool {
        self.sock().is_some_and(Sock::is_unix)
    }
    /// The user of the operating system at the other end of a Unix socket.
    pub fn uid(&self) -> Option<u32> {
        self.sock().and_then(Sock::uid)
    }
    pub fn is_tls(&self) -> bool {
        !matches!(self.base(), Io::Plain(_))
    }
    /// Does the connection stay on this machine?
    pub fn is_local(&self) -> bool {
        let tcp =
            |s: &Sock| matches!(s, Sock::Tcp(s) if s.peer_addr().is_ok_and(|a| a.ip().to_canonical().is_loopback()));
        self.sock().is_some_and(|s| s.is_unix() || tcp(s))
    }
    /// Can a password be sent as it is? Clients and servers agree that it can through a Unix socket.
    pub fn is_secure(&self) -> bool {
        self.is_tls() || self.is_unix()
    }
    /// Read whatever is available. Cancel-safe. 0 = closed.
    pub async fn fill(&mut self) -> io::Result<usize> {
        let idle = match &self.io {
            Io::Plain(s) => Some(s),
            Io::Packed(p) => p.idle(),
            _ => None,
        };
        if let Some(s) = idle {
            if self.rbuf.is_empty() {
                // Most connections are idle most of the time: they need no buffer until something arrives.
                self.rbuf = BytesMut::new();
            }
            s.readable().await?;
        }
        self.rbuf.reserve(self.chunk);
        let room = self.rbuf.capacity() - self.rbuf.len();
        let n = self.io.read_buf(&mut self.rbuf).await?;
        if n == room {
            self.chunk = (self.chunk * 4).min(crate::limit::chunk(CHUNK_MAX));
        } else if n < self.chunk / 4 {
            self.chunk = (self.chunk / 2).max(CHUNK_MIN);
        }
        Ok(n)
    }
    /// Next complete packet with headers (several frames if longer than 16 MB). Cancel-safe.
    pub async fn frame(&mut self) -> io::Result<Option<Bytes>> {
        loop {
            let (mut at, b) = (0, &self.rbuf[..]);
            let complete = loop {
                if b.len() < at + 4 {
                    break false;
                }
                let n = len3(&b[at..]);
                at += 4 + n;
                if b.len() < at {
                    break false;
                }
                if n < 0xff_ffff {
                    break true;
                }
            };
            if complete {
                return Ok(Some(self.rbuf.split_to(at).freeze()));
            }
            if self.rbuf.len() > MAX_COMMAND {
                return Err(io::Error::other("command longer than 1 GB"));
            }
            if self.fill().await? == 0 {
                return if self.rbuf.is_empty() { Ok(None) } else { Err(io::ErrorKind::UnexpectedEof.into()) };
            }
        }
    }
    /// One packet as (sequence number, payload).
    pub async fn packet(&mut self) -> io::Result<(u8, Bytes)> {
        let f = self.frame().await?.ok_or(io::ErrorKind::UnexpectedEof)?;
        Ok((f[3], payload(&f)))
    }
    pub async fn send(&mut self, b: &[u8]) -> io::Result<()> {
        self.io.write_all(b).await?;
        if matches!(self.io, Io::Plain(_)) { Ok(()) } else { self.io.flush().await }
    }
    /// Send a new command to the server.
    pub async fn command(&mut self, b: &[u8]) -> io::Result<()> {
        if let Io::Packed(p) = &mut self.io {
            p.restart();
        }
        self.send(b).await
    }
    pub async fn send_packet(&mut self, seq: u8, p: &[u8]) -> io::Result<()> {
        self.send(&frame(seq, p)).await
    }
}

pub fn len3(b: &[u8]) -> usize {
    b[0] as usize | (b[1] as usize) << 8 | (b[2] as usize) << 16
}

/// Payload of a frame returned by `Conn::frame`.
pub fn payload(f: &Bytes) -> Bytes {
    if len3(f) < 0xff_ffff {
        return f.slice(4..);
    }
    let mut out = BytesMut::with_capacity(f.len());
    let mut at = 0;
    while at < f.len() {
        let n = len3(&f[at..]);
        out.extend_from_slice(&f[at + 4..at + 4 + n]);
        at += 4 + n;
    }
    out.freeze()
}

pub fn frame(mut seq: u8, p: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(p.len() + 8);
    let mut rest = p;
    loop {
        let n = rest.len().min(0xff_ffff);
        out.put_uint_le(n as u64, 3);
        out.put_u8(seq);
        out.extend_from_slice(&rest[..n]);
        rest = &rest[n..];
        seq = seq.wrapping_add(1);
        if n < 0xff_ffff {
            return out.freeze();
        }
    }
}

pub fn error(seq: u8, code: u16, state: &str, msg: &str) -> Bytes {
    let mut p = BytesMut::new();
    p.put_u8(0xff);
    p.put_u16_le(code);
    p.put_u8(b'#');
    p.extend_from_slice(state.as_bytes());
    p.extend_from_slice(msg.as_bytes());
    frame(seq, &p)
}

/// The same instead of a greeting. Clients don't expect the state there, and would show it as part of the message.
pub fn early(e: &Bytes) -> Bytes {
    let p = &e[4..];
    frame(0, &[&p[..3], &p[9..]].concat())
}

/// The server has answered with an error instead of a greeting, for example because it has too many connections.
#[derive(Debug)]
pub struct Refused(pub u16, pub String);
impl std::fmt::Display for Refused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{} (error {})", self.1, self.0)
    }
}
impl std::error::Error for Refused {}

/// (code, message) of an ERR payload.
pub fn parse_error(p: &[u8]) -> (u16, String) {
    let code = if p.len() >= 3 { u16::from_le_bytes([p[1], p[2]]) } else { 0 };
    let m = p.get(3..).unwrap_or(b"");
    let m = if m.first() == Some(&b'#') { m.get(6..).unwrap_or(b"") } else { m };
    (code, String::from_utf8_lossy(m).into_owned())
}

pub fn get_lenenc(b: &mut &[u8]) -> Option<u64> {
    let first = *b.first()?;
    b.advance(1);
    let n = match first {
        0xfc => 2,
        0xfd => 3,
        0xfe => 8,
        0xfb | 0xff => return None,
        v => return Some(v as u64),
    };
    (b.len() >= n).then(|| b.get_uint_le(n))
}
pub fn put_lenenc(b: &mut BytesMut, v: u64) {
    match v {
        0..=250 => b.put_u8(v as u8),
        251..=0xffff => {
            b.put_u8(0xfc);
            b.put_u16_le(v as u16)
        }
        0x1_0000..=0xff_ffff => {
            b.put_u8(0xfd);
            b.put_uint_le(v, 3)
        }
        _ => {
            b.put_u8(0xfe);
            b.put_u64_le(v)
        }
    }
}
pub fn put_nul(b: &mut BytesMut, s: &[u8]) {
    b.extend_from_slice(s);
    b.put_u8(0);
}
pub fn get_nul<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
    let n = b.iter().position(|c| *c == 0)?;
    let s = &b[..n];
    b.advance(n + 1);
    Some(s)
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Expect {
    /// OK, ERR or result sets.
    Result,
    /// The same for a client that asked for a cursor. The server also sets the flag for one in results of a procedure
    /// with a cursor of its own, whose rows follow at once.
    Cursor,
    Prepare,
    /// Rows up to the final packet: COM_STMT_FETCH, COM_FIELD_LIST.
    Rows,
    /// One packet of any form: COM_STATISTICS.
    One,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum St {
    First,
    PrepareOk,
    /// Definitions left; what follows them.
    Defs(u64, After),
    /// EOF packet that ends definitions.
    DefsEof(After),
    Rows,
    One,
    Done,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum After {
    Rows,
    /// More definitions (columns of a prepared statement).
    Defs(u64),
    Done,
}

/// Does the server report nothing but the name of the current database? MariaDB does so after reading a view of
/// another database, although nothing has changed. A query cannot change it: functions may not contain USE.
/// `b`: what follows the warning count of an OK packet.
fn only_schema(mut b: &[u8]) -> bool {
    let r = &mut b;
    let part = |r: &mut &[u8]| {
        let n = get_lenenc(r)? as usize;
        let p = r.get(..n)?;
        *r = &r[n..];
        Some(p.len())
    };
    // The message, then the length of all reports.
    if part(r).is_none() || get_lenenc(r).is_none_or(|n| n == 0 || n != r.len() as u64) {
        return false;
    }
    while let Some((&kind, rest)) = r.split_first() {
        *r = rest;
        if kind != 1 || part(r).is_none() {
            return false;
        }
    }
    true
}

/// Follows a response packet by packet without copying rows.
pub struct Scanner {
    st: St,
    cursor: bool,
    deprecate_eof: bool,
    /// Payload bytes of the current packet that have not arrived yet.
    skip: usize,
    /// The previous frame was full, so the next one continues it.
    cont: bool,
    /// Bytes scanned so far.
    pos: u64,
    pub status: Option<u16>,
    pub status_at: Vec<u32>,
    pub warnings: u16,
    pub result_sets: u32,
    pub error: Option<u16>,
    pub stmt: Option<(u32, u16)>,
    /// The session has changed, but the server does not say how.
    pub unexplained: bool,
    /// The server asks for a local file; the client must send it before the response goes on.
    pub infile: bool,
}

/// What answers this frame, if it is a query or an execution.
pub fn answer(f: &[u8]) -> Expect {
    // COM_STMT_EXECUTE, the number of the statement, flags.
    if f.get(4) == Some(&0x17) && f.get(9).is_some_and(|c| *c != 0) { Expect::Cursor } else { Expect::Result }
}

impl Scanner {
    pub fn new(e: Expect, deprecate_eof: bool) -> Self {
        let st = match e {
            Expect::Result | Expect::Cursor => St::First,
            Expect::Prepare => St::PrepareOk,
            Expect::Rows => St::Rows,
            Expect::One => St::One,
        };
        Scanner {
            st,
            cursor: e == Expect::Cursor,
            deprecate_eof,
            skip: 0,
            cont: false,
            pos: 0,
            status: None,
            status_at: vec![],
            warnings: 0,
            result_sets: 0,
            error: None,
            stmt: None,
            unexplained: false,
            infile: false,
        }
    }
    pub fn done(&self) -> bool {
        self.st == St::Done && self.skip == 0
    }

    /// Look at newly arrived bytes. Returns how many of them can be passed on; the rest is an incomplete
    /// packet that must be offered again together with more data.
    pub fn scan(&mut self, b: &[u8]) -> io::Result<usize> {
        let mut at = 0;
        loop {
            if self.skip > 0 {
                let n = self.skip.min(b.len() - at);
                at += n;
                self.skip -= n;
                if self.skip > 0 {
                    break;
                }
            }
            if self.st == St::Done || self.infile {
                break;
            }
            let rest = &b[at..];
            if rest.len() < 4 {
                break;
            }
            let n = len3(rest);
            if self.cont {
                self.cont = n == 0xff_ffff;
                self.skip = n;
                at += 4;
                continue;
            }
            let Some(&head) = rest.get(4).or((n == 0).then_some(&0)) else { break };
            // Rows and definitions are skipped; everything else is needed as a whole.
            let light = match self.st {
                St::Rows => !matches!(head, 0xfe | 0xff) || n == 0xff_ffff,
                St::Defs(..) => head != 0xff,
                _ => false,
            };
            if !light && rest.len() < 4 + n {
                break;
            }
            let p = &rest[4..(4 + n).min(rest.len())];
            self.packet(head, n, p, self.pos + at as u64 + 4)?;
            self.cont = n == 0xff_ffff;
            self.skip = n;
            at += 4;
        }
        self.pos += at as u64;
        Ok(at)
    }

    fn eof(&mut self, p: &[u8], at: u64) -> io::Result<u16> {
        if p.len() < 5 {
            return Err(io::Error::other("short EOF packet"));
        }
        self.warnings = u16::from_le_bytes([p[1], p[2]]);
        let s = u16::from_le_bytes([p[3], p[4]]);
        self.unexplained |= s & status::SESSION_CHANGED != 0;
        self.status = Some(s);
        self.status_at.push(at as u32 + 3);
        Ok(s)
    }
    fn ok(&mut self, p: &[u8], at: u64) -> io::Result<u16> {
        let mut r = &p[1..];
        get_lenenc(&mut r);
        get_lenenc(&mut r);
        if r.len() < 4 {
            return Err(io::Error::other("short OK packet"));
        }
        let s = u16::from_le_bytes([r[0], r[1]]);
        self.warnings = u16::from_le_bytes([r[2], r[3]]);
        let flagged = s & status::SESSION_CHANGED != 0;
        self.unexplained |= flagged && r.len() == 4;
        self.status = Some(if flagged && only_schema(&r[4..]) { s & !status::SESSION_CHANGED } else { s });
        self.status_at.push((at as usize + p.len() - r.len()) as u32);
        Ok(s)
    }
    fn end(&mut self, s: u16) {
        self.st = if s & status::MORE_RESULTS != 0 { St::First } else { St::Done };
    }
    fn after(&mut self, a: After) {
        self.st = match a {
            After::Rows => St::Rows,
            After::Done | After::Defs(0) => St::Done,
            After::Defs(n) => St::Defs(n, After::Done),
        };
    }

    /// `p` may be cut short for rows and definitions; `n` is the full length.
    fn packet(&mut self, head: u8, n: usize, p: &[u8], at: u64) -> io::Result<()> {
        if head == 0xff && self.st != St::One && !p.is_empty() {
            self.error = Some(parse_error(p).0);
            self.st = St::Done;
            return Ok(());
        }
        match self.st {
            St::First => match head {
                0x00 => {
                    let s = self.ok(p, at)?;
                    self.end(s);
                }
                0xfb => self.infile = true,
                0xfe if p.len() < 9 => {
                    let s = self.eof(p, at)?;
                    self.end(s);
                }
                _ => {
                    let n = get_lenenc(&mut &p[..]).ok_or_else(|| io::Error::other("bad column count"))?;
                    self.result_sets += 1;
                    self.st = St::Defs(n, After::Rows);
                }
            },
            St::PrepareOk => {
                if p.len() < 9 {
                    // MySQL 9.7 says only OK when the user may not SET GLOBAL. There is no statement then.
                    let s = self.ok(p, at)?;
                    self.end(s);
                    return Ok(());
                }
                let cols = u16::from_le_bytes([p[5], p[6]]) as u64;
                let params = u16::from_le_bytes([p[7], p[8]]);
                self.stmt = Some((u32::from_le_bytes([p[1], p[2], p[3], p[4]]), params));
                self.after(After::Defs(if params > 0 { params as u64 } else { cols }));
                if let (St::Defs(n, _), true) = (self.st, params > 0) {
                    self.st = St::Defs(n, After::Defs(cols));
                }
            }
            St::Defs(n, a) => {
                if n > 1 {
                    self.st = St::Defs(n - 1, a);
                } else if self.deprecate_eof {
                    self.after(a);
                } else {
                    self.st = St::DefsEof(a);
                }
            }
            St::DefsEof(a) => {
                let s = self.eof(p, at)?;
                // With a cursor the rows are fetched later.
                self.after(if a == After::Rows && self.cursor && s & status::CURSOR_EXISTS != 0 {
                    After::Done
                } else {
                    a
                });
            }
            St::Rows => {
                if head == 0xfe && n < 0xff_ffff {
                    let s = if self.deprecate_eof && p.len() >= 7 { self.ok(p, at)? } else { self.eof(p, at)? };
                    self.end(s);
                }
            }
            St::One => self.st = St::Done,
            St::Done => {}
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn pk(v: &mut Vec<u8>, p: &[u8]) {
        let seq = v.len() as u8;
        v.extend_from_slice(&frame(seq, p));
    }
    fn run(e: Expect, dep: bool, data: &[u8], step: usize) -> Scanner {
        // Feed in pieces of every size, as the network might.
        let mut s = Scanner::new(e, dep);
        let (mut buf, mut fed, mut passed) = (vec![], 0, 0);
        while !s.done() {
            assert!(fed < data.len(), "never finished: {:?}", s.st);
            let n = step.min(data.len() - fed);
            buf.extend_from_slice(&data[fed..fed + n]);
            fed += n;
            let k = s.scan(&buf).unwrap();
            buf.drain(..k);
            passed += k;
        }
        assert_eq!((passed, buf.len()), (data.len(), 0));
        s
    }

    #[test]
    fn result_sets() {
        let mut v = vec![];
        pk(&mut v, &[2]);
        pk(&mut v, b"col1");
        pk(&mut v, b"col2");
        pk(&mut v, &[0xfe, 0, 0, 2, 0]);
        pk(&mut v, &[1, b'a', 1, b'b']);
        pk(&mut v, &[0xfb, 0xfb]);
        pk(&mut v, &[0xfe, 1, 0, 2, 0]);
        let mut d = vec![];
        pk(&mut d, &[1]);
        pk(&mut d, b"col1");
        pk(&mut d, &[0, 0, 5]);
        pk(&mut d, &[0xfe, 0, 0, 0x22, 0, 3, 0]);
        for step in 1..40 {
            let s = run(Expect::Result, false, &v, step);
            assert_eq!((s.status, s.warnings, s.status_at.len()), (Some(2), 1, 2));
            for at in &s.status_at {
                assert_eq!(v[*at as usize], 2);
            }
            let s = run(Expect::Result, true, &d, step);
            assert_eq!((s.status, s.warnings), (Some(0x22), 3));
            assert_eq!(d[s.status_at[0] as usize], 0x22);
        }
    }

    #[test]
    fn cursors() {
        let mut v = vec![];
        pk(&mut v, &[1]);
        pk(&mut v, b"col1");
        pk(&mut v, &[0xfe, 0, 0, 0x42, 0]);
        let n = v.len();
        pk(&mut v, &[1, b'a']);
        pk(&mut v, &[0xfe, 0, 0, 0x0a, 0]);
        pk(&mut v, &[0, 0, 0, 2, 0, 0, 0]);
        for step in 1..40 {
            assert_eq!(run(Expect::Result, false, &v, step).status, Some(2));
            assert_eq!(run(Expect::Cursor, false, &v[..n], step).status, Some(0x42));
        }
        assert_eq!(answer(&frame(0, &[0x17, 1, 0, 0, 0, 1, 1, 0, 0, 0])), Expect::Cursor);
        assert_eq!(answer(&frame(0, &[0x17, 1, 0, 0, 0, 0, 1, 0, 0, 0])), Expect::Result);
        assert_eq!(answer(&frame(0, b"\x03select")), Expect::Result);
    }

    #[test]
    fn multi_error_prepare() {
        let mut v = vec![];
        pk(&mut v, &[0, 0, 0, 0x0a, 0, 0, 0]);
        pk(&mut v, &[1]);
        pk(&mut v, b"c");
        pk(&mut v, &[0xff, 0x28, 0x04, b'#', b'4', b'2', b'0', b'0', b'0', b'x']);
        for step in 1..20 {
            assert_eq!(run(Expect::Result, true, &v, step).error, Some(1064));
        }
        let mut p = vec![];
        pk(&mut p, &[0, 7, 0, 0, 0, 1, 0, 2, 0, 0, 0, 0]);
        pk(&mut p, b"p1");
        pk(&mut p, b"p2");
        pk(&mut p, &[0xfe, 0, 0, 2, 0]);
        pk(&mut p, b"c1");
        pk(&mut p, &[0xfe, 0, 0, 2, 0]);
        for step in 1..20 {
            assert_eq!(run(Expect::Prepare, false, &p, step).stmt, Some((7, 2)));
        }
        let mut p = vec![];
        pk(&mut p, &[0, 7, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0]);
        run(Expect::Prepare, true, &p, 3);
    }

    #[test]
    fn huge_rows() {
        // A row of exactly 16 MB - 1 is followed by an empty frame; its first byte may look like an EOF.
        let mut v = vec![];
        pk(&mut v, &[1]);
        pk(&mut v, b"c");
        pk(&mut v, &vec![0xfe; 0xff_ffff]);
        pk(&mut v, &[0xfe, 0, 0, 2, 0, 0, 0]);
        for step in [16 << 10, 1 << 20, 1_000_003] {
            let s = run(Expect::Result, true, &v, step);
            assert_eq!((s.status, s.result_sets, s.status_at.len()), (Some(2), 1, 1));
        }
    }

    #[test]
    fn current_database_reported() {
        assert!(only_schema(b"\0\x03\x01\x01\0"));
        assert!(only_schema(b"\0\x04\x01\x02\x01e"));
        // Nothing said, a variable, both, cut short.
        assert!(!only_schema(b""));
        assert!(!only_schema(b"\0\0"));
        assert!(!only_schema(b"\0\x06\0\x04\x01a\x01b"));
        assert!(!only_schema(b"\0\x0a\x01\x02\x01e\0\x04\x01a\x01b"));
        assert!(!only_schema(b"\0\x04\x01\x05\x01e"));
        assert!(!only_schema(b"\0\x09\x01\x02\x01e"));
    }
}
