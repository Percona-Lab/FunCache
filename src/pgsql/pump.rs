//! Passes everything between client and server, in both directions at the same time.
//!
//! PostgreSQL clients may send more while results arrive, and the server can say something at any time. So neither
//! direction may ever wait for the other.

use super::wire::{Grabbed, Tracker};
use crate::mysql::wire::{Conn, Io};
use bytes::{Buf, BytesMut};
use std::io;
use std::pin::Pin;
use std::task::{Context, Poll, ready};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

const PIECE: usize = 16 << 10;

/// One direction.
#[derive(Default)]
struct Way {
    /// Read and not yet written.
    buf: BytesMut,
    track: Tracker,
    flush: bool,
    /// The sender has closed its connection.
    end: bool,
    closed: bool,
    /// Stop before passing on that something is finished; and that is so now.
    hold: bool,
    held: bool,
}

impl Way {
    /// Move what can be moved now. Ready = the sender has closed and everything has been passed on.
    fn poll(
        &mut self,
        cx: &mut Context<'_>,
        from: &mut Io,
        to: &mut Io,
        seen: &mut impl FnMut(u8, u8),
    ) -> Poll<io::Result<()>> {
        loop {
            if self.held {
                return Poll::Pending;
            }
            while !self.buf.is_empty() {
                let n = ready!(Pin::new(&mut *to).poll_write(cx, &self.buf))?;
                if n == 0 {
                    return Poll::Ready(Err(io::ErrorKind::WriteZero.into()));
                }
                self.buf.advance(n);
                self.flush = true;
            }
            if self.end {
                if !self.closed {
                    ready!(Pin::new(&mut *to).poll_shutdown(cx))?;
                    self.closed = true;
                }
                return Poll::Ready(Ok(()));
            }
            let mut space = [const { std::mem::MaybeUninit::uninit() }; PIECE];
            let mut b = ReadBuf::uninit(&mut space);
            match Pin::new(&mut *from).poll_read(cx, &mut b)? {
                Poll::Ready(()) if b.filled().is_empty() => self.end = true,
                Poll::Ready(()) => {
                    let (hold, mut held) = (self.hold, false);
                    self.track.feed(b.filled(), |k, s| {
                        held |= hold && k == b'Z';
                        seen(k, s)
                    });
                    self.held = held;
                    self.buf.extend_from_slice(b.filled());
                }
                Poll::Pending => {
                    // Most connections are idle most of the time: they need no buffer until something arrives.
                    self.buf = BytesMut::new();
                    if self.flush {
                        ready!(Pin::new(&mut *to).poll_flush(cx))?;
                        self.flush = false;
                    }
                    return Poll::Pending;
                }
            }
        }
    }
    fn empty(&self) -> bool {
        self.buf.is_empty() && !self.flush && self.track.whole()
    }
}

/// What a session does.
pub struct State {
    /// Requests that the server has not finished.
    pub waiting: u64,
    /// I = idle, T = in a transaction, E = in a failed transaction.
    pub transaction: u8,
    /// Queries started by the client.
    pub queries: u64,
    /// Messages that no Sync has followed yet.
    pub loose: bool,
    pub errors: u64,
}
impl State {
    pub fn idle(&self) -> bool {
        self.waiting == 0 && !self.loose
    }
}

pub struct Pump {
    up: Way,
    down: Way,
    pub state: State,
}

pub enum Event {
    /// `state` has changed, or everything is done.
    Changed,
    End,
}

impl Pump {
    /// `client.rbuf` may have the start of what is to be passed on.
    /// `waiting`: requests that the server is working on already.
    pub fn new(client: &mut Conn, back: &mut Conn, transaction: u8, waiting: u64) -> Self {
        let state = State { waiting, transaction, queries: 0, loose: false, errors: 0 };
        let mut p = Pump { up: Way::default(), down: Way::default(), state };
        p.up.track.grab = b"PBECQ";
        p.down.track.grab = b"S";
        p.up.buf = std::mem::take(&mut client.rbuf);
        p.down.buf = std::mem::take(&mut back.rbuf);
        let (up, down) = (p.up.buf.clone(), p.down.buf.clone());
        p.up.track.feed(&up, |k, _| p.state.sent(k));
        p.down.track.feed(&down, |k, s| p.state.received(k, s));
        p
    }
    /// From now on, `finished` tells when a request is finished, before the client knows.
    pub fn hold(&mut self) {
        self.down.hold = true;
    }
    /// What the client has asked for until now, if something is finished. The client hears of it after the next `run`.
    pub fn finished(&mut self) -> Option<&[Grabbed]> {
        std::mem::take(&mut self.down.held).then_some(&self.up.track.got[..])
    }
    /// What the client has asked for, and the parameters that the server has told.
    pub fn got(&mut self) -> (Vec<Grabbed>, Vec<Grabbed>) {
        (std::mem::take(&mut self.up.track.got), std::mem::take(&mut self.down.track.got))
    }
    /// Is nothing on its way, and nothing open?
    pub fn done(&self) -> bool {
        self.state.idle() && self.up.empty() && self.down.empty()
    }
    /// Cancel-safe.
    pub async fn run(&mut self, client: &mut Conn, back: &mut Conn) -> io::Result<Event> {
        std::future::poll_fn(|cx| {
            let before = (self.state.waiting > 0, self.state.transaction, self.state.queries);
            // The server first: when it has closed, a client that cannot be reached any more does not matter.
            let state = &mut self.state;
            let down = self.down.poll(cx, &mut back.io, &mut client.io, &mut |k, s| state.received(k, s))?;
            if down.is_ready() {
                return Poll::Ready(Ok(Event::End));
            }
            // After the client has closed, the server still finishes what it does, as without a proxy.
            if let Poll::Ready(Err(e)) = self.up.poll(cx, &mut client.io, &mut back.io, &mut |k, _| state.sent(k)) {
                // The server may have said why it has closed.
                let _ = self.down.poll(cx, &mut back.io, &mut client.io, &mut |k, s| state.received(k, s));
                return Poll::Ready(Err(e));
            }
            if self.down.held
                || before != (self.state.waiting > 0, self.state.transaction, self.state.queries)
                || self.done()
            {
                return Poll::Ready(Ok(Event::Changed));
            }
            Poll::Pending
        })
        .await
    }
}

impl State {
    fn sent(&mut self, kind: u8) {
        match kind {
            // Query, Sync, FunctionCall: the server answers with one ReadyForQuery each.
            b'Q' | b'S' | b'F' => (self.waiting, self.loose) = (self.waiting + 1, self.loose && kind != b'S'),
            b'P' | b'B' | b'D' | b'E' | b'C' => self.loose = true,
            _ => {}
        }
        // Execute.
        if matches!(kind, b'Q' | b'E') {
            self.queries += 1;
        }
    }
    fn received(&mut self, kind: u8, state: u8) {
        if kind == b'Z' {
            self.waiting = self.waiting.saturating_sub(1);
            self.transaction = state;
        }
        self.errors += (kind == b'E') as u64;
    }
}

#[cfg(test)]
mod tests {
    use super::super::wire::build;
    use super::*;
    use crate::net::Sock;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::net::UnixStream;

    /// Both sides send a lot before they read: a proxy that waits for one direction would hang.
    #[tokio::test]
    async fn neither_direction_waits() {
        let (mut c, a) = UnixStream::pair().unwrap();
        let (mut s, b) = UnixStream::pair().unwrap();
        let (mut a, mut b) = (Conn::new(Sock::Unix(a)), Conn::new(Sock::Unix(b)));
        let proxy = tokio::spawn(async move {
            let mut p = Pump::new(&mut a, &mut b, b'I', 0);
            // A session leaves the pump when everything is done.
            while !(p.done() && p.state.queries == 1) {
                if let Event::End = p.run(&mut a, &mut b).await.unwrap() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            (p.state.queries, p.state.waiting, p.state.transaction)
        });
        let (up, down) = (build(b'Q', &[7; 3 << 20]), [build(b'D', &[9; 3 << 20]), build(b'Z', b"T")].concat());
        let server = tokio::spawn({
            let (up, down) = (up.clone(), down.clone());
            async move {
                // First everything out. The client reads that only after it has sent everything itself.
                let (mut r, mut w) = s.split();
                let mut got = vec![0; up.len()];
                r.read_exact(&mut got[..5]).await.unwrap();
                let (x, y) = tokio::join!(w.write_all(&down), async {
                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                    r.read_exact(&mut got[5..]).await
                });
                x.unwrap();
                y.unwrap();
                assert!(got == up);
            }
        });
        c.write_all(&up).await.unwrap();
        let mut got = vec![0; down.len()];
        c.read_exact(&mut got).await.unwrap();
        assert!(got == down);
        server.await.unwrap();
        drop(c);
        assert_eq!(proxy.await.unwrap(), (1, 0, b'T'));
    }
}
