//! What proxies and cache nodes say to each other. A frame: length of the rest u32, request id u32, length of the head
//! u16, head (postcard), then the bytes of a result, if any. Answers may come in any order.

use crate::cache::Stored;
use anyhow::{Context, Result, ensure};
use bytes::{Buf, Bytes, BytesMut};
use serde::{Deserialize, Serialize};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, BufWriter};
use tokio::sync::mpsc;

/// Proxies and nodes with different numbers do not talk to each other.
pub const VERSION: u16 = 1;
/// Results are up to 8 MB.
const LARGEST: usize = 10 << 20;

#[derive(Debug, Serialize, Deserialize)]
pub enum Ask {
    /// Always the first.
    Hello { version: u16, secret: [u8; 32] },
    /// A result, but not this version of it. With `lease`: or the right to produce it. If somebody else has that right,
    /// wait this long for the result.
    Get { key: u128, lease: bool, wait_ms: u32, not: u64 },
    /// Store a result, and give back the right to produce it.
    Put { key: u128, group: String, user: String, created: u64, expires: u64 },
    /// Give back the right to produce a result.
    Release { key: u128 },
    /// How full is it, and what has this server group there?
    Stats { group: String },
}

#[derive(Debug, Serialize, Deserialize)]
pub enum Answer {
    Welcome,
    /// The result follows.
    Hit {
        version: u64,
    },
    /// Nobody has the result. The caller now has the right to produce it.
    Lease,
    Missing,
    /// Another proxy produces it. The answer comes later.
    Wait,
    /// Another proxy still produces it.
    Busy,
    /// With its size there.
    Stored {
        size: u64,
    },
    /// There is a newer result.
    Newer,
    /// Larger than what fits.
    TooLarge,
    Stats(NodeStats),
}

#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct NodeStats {
    pub max_bytes: u64,
    pub bytes: u64,
    pub entries: u64,
    /// Valid results that made room for others, since the start.
    pub evicted: u64,
    /// It has handed over what belongs to nodes that came before this time, ms since epoch.
    pub settled: u64,
    /// Bytes of each user in the server group.
    pub users: Vec<(String, u64)>,
}

/// A frame on its way: everything before the result, and the result.
pub type Frame = (Vec<u8>, Bytes);

pub fn frame(id: u32, head: &impl Serialize, tail: Bytes) -> Frame {
    let mut v = vec![0; 10];
    v = postcard::to_extend(head, v).expect("a head can always be written");
    let n = v.len() - 10;
    v[..4].copy_from_slice(&((6 + n + tail.len()) as u32).to_le_bytes());
    v[4..8].copy_from_slice(&id.to_le_bytes());
    v[8..10].copy_from_slice(&(n as u16).to_le_bytes());
    (v, tail)
}

/// Collects frames. Giving up on `next` loses nothing.
#[derive(Default)]
pub struct Reader {
    buf: BytesMut,
}
impl Reader {
    /// (request id, head, result). None: the other side has closed the connection. `seen` is called whenever something comes.
    pub async fn next(
        &mut self,
        r: &mut (impl AsyncRead + Unpin),
        seen: impl Fn(),
    ) -> Result<Option<(u32, Bytes, Bytes)>> {
        loop {
            if self.buf.len() >= 4 {
                let n = u32::from_le_bytes(self.buf[..4].try_into().unwrap()) as usize;
                ensure!((6..=LARGEST).contains(&n), "a frame of {n} bytes");
                if self.buf.len() >= 4 + n {
                    self.buf.advance(4);
                    let mut f = self.buf.split_to(n).freeze();
                    let (id, head) = (f.get_u32_le(), f.get_u16_le() as usize);
                    ensure!(head <= f.len(), "a frame with a wrong length inside");
                    let head = f.split_to(head);
                    return Ok(Some((id, head, f)));
                }
                self.buf.reserve(4 + n - self.buf.len());
            }
            self.buf.reserve(16 << 10);
            if r.read_buf(&mut self.buf).await? == 0 {
                return Ok(None);
            }
            seen();
        }
    }
}

/// Write what comes through the channel, several frames at once if they are there.
/// `large` is set while there is so much that an answer can take longer.
pub async fn write(w: impl AsyncWrite + Unpin, mut rx: mpsc::Receiver<Frame>, large: &AtomicBool) -> Result<()> {
    let mut w = BufWriter::with_capacity(32 << 10, w);
    while let Some(mut f) = rx.recv().await {
        loop {
            if f.1.len() > 64 << 10 {
                large.store(true, Relaxed);
            }
            w.write_all(&f.0).await?;
            w.write_all(&f.1).await?;
            match rx.try_recv() {
                Ok(next) => f = next,
                Err(_) => break,
            }
        }
        w.flush().await?;
        large.store(false, Relaxed);
    }
    Ok(())
}

/// In front of the response of the server, in a stored result.
#[derive(Serialize, Deserialize)]
struct Head {
    s: Stored,
    user: String,
    lz4: bool,
}

/// A result as nodes keep it. They only look at its cost: `run_us`.
pub fn encode(s: &Stored, user: &str, shrink: &crate::pack::Shrink) -> Result<Bytes> {
    // Space there and the way to it cost more than in the local cache: any saving is worth it, but not the attempt if
    // the results of this query never get smaller.
    let small = s.wire.len() < 1000;
    let body = if small || shrink.promising(0.05, 50) { lz4_flex::compress_prepend_size(&s.wire) } else { vec![] };
    if !small && !body.is_empty() {
        shrink.learn(s.wire.len(), body.len());
    }
    let lz4 = !body.is_empty() && body.len() < s.wire.len();
    let body = if lz4 { &body[..] } else { &s.wire[..] };
    let v = postcard::to_extend(&Head { s: s.clone(), user: user.into(), lz4 }, Vec::with_capacity(body.len() + 100))?;
    Ok([&v[..], body].concat().into())
}
/// How long the query took.
pub fn run_us(b: &[u8]) -> Option<u64> {
    postcard::take_from_bytes::<Head>(b).ok().map(|(h, _)| h.s.runtime_us)
}
/// The result, and whose it is.
pub fn decode(b: &Bytes) -> Result<(Stored, String)> {
    let (h, body) = postcard::take_from_bytes::<Head>(b).context("a result that cannot be read")?;
    let mut s = h.s;
    s.wire = if h.lz4 { lz4_flex::decompress_size_prepended(body)?.into() } else { b.slice_ref(body) };
    ensure!(
        s.status_at.len() < 256 && s.status_at.iter().all(|&a| a as usize + 2 <= s.wire.len()),
        "a result that is too short"
    );
    Ok((s, h.user))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cache::Times;

    #[tokio::test]
    async fn frames() {
        let (a, b) = tokio::io::duplex(100);
        let (tx, rx) = mpsc::channel(10);
        let writer = tokio::spawn(async move { write(a, rx, &AtomicBool::new(false)).await });
        let big = Bytes::from(vec![7; 300_000]);
        for i in 0..20u32 {
            let tail = if i % 3 == 0 { big.clone() } else { Bytes::new() };
            let tx = tx.clone();
            tokio::spawn(async move { tx.send(frame(i, &Ask::Release { key: i as u128 }, tail)).await });
        }
        drop(tx);
        let (mut r, mut b, mut n) = (Reader::default(), b, 0);
        while let Some((id, head, tail)) = r.next(&mut b, || ()).await.unwrap() {
            let Ask::Release { key } = postcard::from_bytes(&head).unwrap() else { panic!() };
            assert_eq!((key, tail.len()), (id as u128, if id % 3 == 0 { 300_000 } else { 0 }));
            n += 1;
        }
        assert_eq!(n, 20);
        writer.await.unwrap().unwrap();
        // Nonsense ends the connection instead of taking memory.
        assert!(Reader::default().next(&mut &[255u8; 20][..], || ()).await.is_err());
    }

    #[test]
    fn results_come_back_as_they_were() {
        for (len, end) in [(10, 0u8), (5_000, 0), (5_000, 1)] {
            let wire: Vec<u8> = (0..len).map(|i: usize| if end == 0 { 1 } else { ((i * i * 31) >> 3) as u8 }).collect();
            let s = Stored {
                times: Times { created: 5, expires: 9, pos: 7, runtime_us: 3, client_run: 4 },
                status_at: vec![2],
                load: 0.0,
                wire: wire.clone().into(),
            };
            let b = encode(&s, "me", &Default::default()).unwrap();
            let (t, user) = decode(&b).unwrap();
            assert_eq!((t.wire.to_vec(), t.created, t.expires, t.pos, user.as_str()), (wire, 5, 9, 7, "me"));
            assert!(decode(&b.slice(..5)).is_err());
        }
    }
}
