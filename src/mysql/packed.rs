//! Compression in the client protocol: everything after the login goes through packets of its own, with a header of 7 bytes.

use super::wire::{Io, len3};
use crate::net::Sock;
use bytes::{Buf, BufMut, Bytes, BytesMut};
use std::cell::RefCell;
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Method {
    Zlib(u32),
    Zstd(i32),
}

/// Shorter packets are sent as they are, as servers and clients do.
const MIN: usize = 50;
/// Compressed packets are at least this long before compression if more follows.
const CHUNK: usize = 64 << 10;
/// Bytes that are taken at once.
const TAKE: usize = 256 << 10;
const MAX: usize = 0xff_ffff;

pub struct Packed {
    io: Io,
    method: Method,
    /// Number of the next packet.
    seq: u8,
    /// Arrived, still compressed.
    raw: BytesMut,
    /// Not read yet.
    plain: Bytes,
    /// Written, not compressed yet.
    buf: BytesMut,
    /// Length of the complete packets at its beginning, as far as we have looked.
    whole: usize,
    /// Not sent yet.
    out: BytesMut,
}

impl Packed {
    pub fn new(io: Io, method: Method) -> Self {
        let (raw, buf, out) = Default::default();
        Packed { io, method, seq: 0, raw, plain: Bytes::new(), buf, whole: 0, out }
    }
    pub fn inner(&self) -> &Io {
        &self.io
    }
    /// Has everything that arrived been read?
    pub fn is_empty(&self) -> bool {
        self.raw.is_empty() && self.plain.is_empty()
    }
    /// The socket, if nothing can be read before something arrives there.
    pub fn idle(&self) -> Option<&Sock> {
        if let (Io::Plain(s), true) = (&self.io, self.is_empty()) { Some(s) } else { None }
    }
    /// A new command starts with number 0.
    pub fn restart(&mut self) {
        self.seq = 0;
    }

    fn unpack(&mut self) -> io::Result<bool> {
        if self.raw.len() < 7 || self.raw.len() < 7 + len3(&self.raw) {
            return Ok(false);
        }
        let (n, size) = (len3(&self.raw), len3(&self.raw[4..]));
        self.seq = self.raw[3].wrapping_add(1);
        self.raw.advance(7);
        let b = self.raw.split_to(n).freeze();
        self.plain = if size == 0 { b } else { decompress(self.method, &b, size)?.into() };
        if self.raw.is_empty() {
            // Idle connections need no buffer.
            self.raw = BytesMut::new();
        }
        Ok(true)
    }
    /// Compress what is ready: always up to the end of a packet. Some clients (Connector/Python) cannot read packets
    /// that are spread over more than two compressed ones, which servers do not send.
    fn pack(&mut self, all: bool) -> io::Result<bool> {
        while self.whole < CHUNK {
            let Some(rest) = self.buf.get(self.whole..).filter(|r| r.len() >= 4) else { break };
            let n = 4 + len3(rest);
            if rest.len() < n {
                break;
            }
            self.whole += n;
        }
        if self.whole == 0 || self.whole < CHUNK && !all {
            return Ok(false);
        }
        let b = self.buf.split_to(std::mem::take(&mut self.whole));
        for b in b.chunks(MAX) {
            let small =
                if b.len() < MIN { None } else { Some(compress(self.method, b)?).filter(|c| c.len() < b.len()) };
            let (body, size) = small.as_deref().map_or((b, 0), |c| (c, b.len()));
            self.out.reserve(7 + body.len());
            self.out.put_uint_le(body.len() as u64, 3);
            self.out.put_u8(self.seq);
            self.out.put_uint_le(size as u64, 3);
            self.out.extend_from_slice(body);
            self.seq = self.seq.wrapping_add(1);
        }
        if self.buf.is_empty() {
            self.buf = BytesMut::new();
        }
        Ok(true)
    }
    /// Send what is ready.
    fn push(&mut self, cx: &mut Context<'_>, all: bool) -> Poll<io::Result<()>> {
        loop {
            ready!(self.drain(cx))?;
            if !self.pack(all)? {
                return Poll::Ready(Ok(()));
            }
        }
    }
    fn drain(&mut self, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        while !self.out.is_empty() {
            let n = ready!(Pin::new(&mut self.io).poll_write(cx, &self.out))?;
            if n == 0 {
                return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
            }
            self.out.advance(n);
        }
        self.out = BytesMut::new();
        Poll::Ready(Ok(()))
    }
}

impl AsyncRead for Packed {
    fn poll_read(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &mut ReadBuf<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        while me.plain.is_empty() {
            if me.unpack()? {
                continue;
            }
            let mut part = [std::mem::MaybeUninit::uninit(); 16 << 10];
            let mut part = ReadBuf::uninit(&mut part);
            ready!(Pin::new(&mut me.io).poll_read(cx, &mut part))?;
            if part.filled().is_empty() {
                let whole = me.raw.is_empty();
                return Poll::Ready(if whole { Ok(()) } else { Err(io::ErrorKind::UnexpectedEof.into()) });
            }
            me.raw.extend_from_slice(part.filled());
        }
        let n = me.plain.len().min(b.remaining());
        b.put_slice(&me.plain.split_to(n));
        Poll::Ready(Ok(()))
    }
}

impl AsyncWrite for Packed {
    fn poll_write(self: Pin<&mut Self>, cx: &mut Context<'_>, b: &[u8]) -> Poll<io::Result<usize>> {
        let me = self.get_mut();
        ready!(me.push(cx, false))?;
        let n = b.len().min(TAKE);
        me.buf.extend_from_slice(&b[..n]);
        Poll::Ready(Ok(n))
    }
    fn poll_flush(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.push(cx, true))?;
        Pin::new(&mut me.io).poll_flush(cx)
    }
    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<io::Result<()>> {
        let me = self.get_mut();
        ready!(me.push(cx, true))?;
        Pin::new(&mut me.io).poll_shutdown(cx)
    }
}

// The working memory is large, and needed for a moment only: one for each thread, not for each connection.
thread_local! {
    static ZLIB: RefCell<Option<(u32, flate2::Compress)>> = const { RefCell::new(None) };
    static UNZLIB: RefCell<flate2::Decompress> = RefCell::new(flate2::Decompress::new(true));
    static ZSTD: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static UNZSTD: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

fn bad(e: impl std::fmt::Display) -> io::Error {
    io::Error::other(format!("compression: {e}"))
}

fn compress(m: Method, b: &[u8]) -> io::Result<Vec<u8>> {
    match m {
        Method::Zlib(level) => ZLIB.with_borrow_mut(|z| {
            let (l, c) = z.get_or_insert_with(|| (level, flate2::Compress::new(flate2::Compression::new(level), true)));
            if *l != level {
                (*l, *c) = (level, flate2::Compress::new(flate2::Compression::new(level), true));
            }
            c.reset();
            // Always enough. When zlib-rs 0.6.10 has not come to the end, it writes nonsense after a reset (level 1).
            let mut out = Vec::with_capacity(b.len() + b.len() / 7 + 64);
            let end = c.compress_vec(b, &mut out, flate2::FlushCompress::Finish);
            if !matches!(end, Ok(flate2::Status::StreamEnd)) {
                *z = None;
                return Err(bad("unfinished"));
            }
            Ok(out)
        }),
        Method::Zstd(level) => ZSTD.with_borrow_mut(|z| {
            if z.is_none() {
                *z = Some(zstd::bulk::Compressor::new(level)?);
            }
            let c = z.as_mut().unwrap();
            c.set_compression_level(level)?;
            c.compress(b)
        }),
    }
}

/// `size` is what the other side says, at most 16 MB.
fn decompress(m: Method, b: &[u8], size: usize) -> io::Result<Vec<u8>> {
    let out = match m {
        Method::Zlib(_) => UNZLIB.with_borrow_mut(|z| {
            z.reset(true);
            let mut out = Vec::with_capacity(size);
            let end = z.decompress_vec(b, &mut out, flate2::FlushDecompress::Finish).map_err(bad)?;
            if end == flate2::Status::StreamEnd { Ok(out) } else { Err(bad("a packet is longer than it says")) }
        })?,
        Method::Zstd(_) => UNZSTD.with_borrow_mut(|z| {
            if z.is_none() {
                *z = Some(zstd::bulk::Decompressor::new()?);
            }
            z.as_mut().unwrap().decompress(b, size)
        })?,
    };
    if out.len() == size { Ok(out) } else { Err(bad("a packet does not have the length that it says")) }
}

#[cfg(test)]
mod tests {
    use super::super::wire::frame;
    use super::*;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};

    #[tokio::test]
    async fn round_trips() {
        for m in [Method::Zlib(1), Method::Zlib(9), Method::Zstd(3), Method::Zstd(-1)] {
            let (a, b) = tokio::net::UnixStream::pair().unwrap();
            let pack = |s| Packed::new(Io::Plain(Sock::Unix(s)), m);
            let (mut a, mut b) = (pack(a), pack(b));
            // Repetitive, random (which cannot be made smaller), and tiny.
            let mut random = vec![0; 700_000];
            aws_lc_rs::rand::fill(&mut random).unwrap();
            let small = frame(0, b"some row").repeat(50_000);
            for data in [b"abcdefgh".repeat(100_000), random, b"x".to_vec(), vec![7; MIN], vec![1; MAX + 5]] {
                let data = [&small[..], &frame(0, &data)].concat();
                let n = data.len();
                let copy = data.clone();
                let w = tokio::spawn(async move {
                    a.write_all(&data).await.unwrap();
                    a.flush().await.unwrap();
                    a
                });
                let mut got = vec![0; n];
                b.read_exact(&mut got).await.unwrap();
                assert!(got == copy, "{m:?} {n}");
                a = w.await.unwrap();
                assert_eq!(a.seq, b.seq);
            }
            // An answer goes on with the numbers; a new command starts again.
            b.write_all(b"\x06\0\0\x01ans").await.unwrap();
            b.flush().await.unwrap();
            assert_eq!((b.out.len(), b.buf.len()), (0, 7), "half a packet waits");
            b.write_all(b"wer").await.unwrap();
            b.flush().await.unwrap();
            a.read_exact(&mut [0; 10]).await.unwrap();
            b.restart();
            assert_eq!(b.seq, 0);
        }
    }

    #[test]
    fn nonsense() {
        for m in [Method::Zlib(1), Method::Zstd(1)] {
            assert!(decompress(m, b"nonsense", 100).is_err());
            let c = compress(m, &[1; 1000]).unwrap();
            assert!(c.len() < 100 && decompress(m, &c, 1000).unwrap() == [1; 1000]);
            assert!(decompress(m, &c, 999).is_err() && decompress(m, &c, 2000).is_err());
            // Works again after errors.
            assert!(decompress(m, &c, 1000).is_ok());
        }
    }
}
