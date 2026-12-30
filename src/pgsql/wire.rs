//! Messages of the PostgreSQL protocol, version 3: a type, a length that includes itself, and the content.

use crate::mysql::wire::Conn;
use bytes::{BufMut, Bytes, BytesMut};
use std::io;

/// Requests that come instead of a protocol version.
pub const CANCEL: u32 = 80877102;
pub const SSL: u32 = 80877103;
pub const GSSENC: u32 = 80877104;

/// During a login, no message is longer. (Tokens of Kerberos and OAuth can be long.)
const MAX_LOGIN: usize = 1 << 20;

/// The next message with its header. None = closed. Cancel-safe.
pub async fn message(c: &mut Conn) -> io::Result<Option<Bytes>> {
    loop {
        if let Some(h) = c.rbuf.get(..5) {
            let n = u32::from_be_bytes(h[1..].try_into().unwrap()) as usize;
            if !(4..=MAX_LOGIN).contains(&n) {
                return Err(io::Error::other("bad message during login"));
            }
            if c.rbuf.len() > n {
                return Ok(Some(c.rbuf.split_to(n + 1).freeze()));
            }
        }
        if c.fill().await? == 0 {
            return if c.rbuf.is_empty() { Ok(None) } else { Err(io::ErrorKind::UnexpectedEof.into()) };
        }
    }
}

pub fn build(kind: u8, content: &[u8]) -> Bytes {
    let mut b = BytesMut::with_capacity(5 + content.len());
    b.put_u8(kind);
    b.put_u32(content.len() as u32 + 4);
    b.put_slice(content);
    b.freeze()
}

/// An error that ends the session.
pub fn fatal(code: &str, text: &str) -> Bytes {
    build(b'E', format!("SFATAL\0VFATAL\0C{code}\0M{text}\0\0").as_bytes())
}

/// SQL state and text of an error.
pub fn parse_error(m: &[u8]) -> (String, String) {
    let m = m.get(5..).unwrap_or_default();
    (field(m, b'C'), field(m, b'M'))
}
/// One field of an error or notice.
pub fn field(m: &[u8], k: u8) -> String {
    let f = m.split(|b| *b == 0).find(|f| f.first() == Some(&k));
    f.map(|f| String::from_utf8_lossy(&f[1..]).into_owned()).unwrap_or_default()
}
/// An error that leaves the session as it is.
pub fn error(code: &str, text: &str) -> Bytes {
    build(b'E', format!("SERROR\0VERROR\0C{code}\0M{text}\0\0").as_bytes())
}

/// The first message of a client, which has no type: name and value of parameters.
pub struct Startup {
    pub raw: Bytes,
    pub user: String,
    pub parameters: Vec<(String, String)>,
}
impl Startup {
    pub fn parse(raw: Bytes) -> Option<Self> {
        let mut words = raw.get(8..)?.split(|b| *b == 0).map(String::from_utf8_lossy);
        let mut parameters = vec![];
        while let Some(k) = words.next().filter(|k| !k.is_empty()) {
            parameters.push((k.into_owned(), words.next()?.into_owned()));
        }
        let user = parameters.iter().find(|p| p.0 == "user" && !p.1.is_empty())?.1.clone();
        Some(Startup { user, raw, parameters })
    }
    pub fn get(&self, name: &str) -> Option<&str> {
        self.parameters.iter().find(|p| p.0 == name).map(|p| p.1.as_str())
    }
    pub fn database(&self) -> &str {
        self.get("database").filter(|d| !d.is_empty()).unwrap_or(&self.user)
    }
}

/// Follows a stream of messages that arrives in pieces, without keeping them.
#[derive(Default)]
pub struct Tracker {
    head: [u8; 5],
    have: usize,
    skip: usize,
    /// The next byte is the first one of a ReadyForQuery.
    state: bool,
    /// Copies of messages of these kinds; of long ones only the start.
    pub grab: &'static [u8],
    pub got: Vec<Grabbed>,
    part: Option<(BytesMut, usize)>,
}

pub struct Grabbed {
    pub kind: u8,
    pub text: Bytes,
    pub cut: bool,
}

/// Longer requests are passed on without looking at them.
pub const MAX_REQUEST: usize = 1 << 20;
impl Tracker {
    /// Calls `f` with the type of each message; for ReadyForQuery also with the state of the transaction.
    pub fn feed(&mut self, mut b: &[u8], mut f: impl FnMut(u8, u8)) {
        while !b.is_empty() {
            if self.skip > 0 {
                if std::mem::take(&mut self.state) {
                    f(b'Z', b[0]);
                }
                let n = self.skip.min(b.len());
                self.skip -= n;
                if let Some((p, max)) = &mut self.part {
                    p.extend_from_slice(&b[..n.min(*max - p.len())]);
                    if self.skip == 0 {
                        let cut = *max < MAX_REQUEST;
                        let text = std::mem::take(p).freeze();
                        self.got.push(Grabbed { kind: self.head[0], text, cut });
                        self.part = None;
                    }
                }
                b = &b[n..];
                continue;
            }
            let n = (5 - self.have).min(b.len());
            self.head[self.have..self.have + n].copy_from_slice(&b[..n]);
            self.have += n;
            b = &b[n..];
            if self.have == 5 {
                self.have = 0;
                self.skip = (u32::from_be_bytes(self.head[1..].try_into().unwrap()) as usize).saturating_sub(4);
                self.state = self.head[0] == b'Z' && self.skip > 0;
                if self.grab.contains(&self.head[0]) {
                    match self.skip {
                        0 => self.got.push(Grabbed { kind: self.head[0], text: Bytes::new(), cut: false }),
                        1..=MAX_REQUEST => self.part = Some((BytesMut::with_capacity(self.skip), MAX_REQUEST)),
                        _ => self.part = Some((BytesMut::new(), 4 << 10)),
                    }
                }
                if !self.state {
                    f(self.head[0], 0);
                }
            }
        }
    }
    /// Between two messages?
    pub fn whole(&self) -> bool {
        self.skip == 0 && self.have == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn messages_in_pieces() {
        let all = [build(b'T', b"abcdef"), build(b'D', b""), build(b'Z', b"T"), build(b'C', b"x\0"), build(b'Z', b"I")];
        let all = all.concat();
        for n in 1..=all.len() {
            let (mut t, mut seen) = (Tracker { grab: b"DC", ..Default::default() }, vec![]);
            all.chunks(n).for_each(|c| t.feed(c, |k, s| seen.push((k, s))));
            assert_eq!(seen, [(b'T', 0), (b'D', 0), (b'Z', b'T'), (b'C', 0), (b'Z', b'I')], "pieces of {n}");
            assert!(t.whole());
            let got: Vec<_> = t.got.iter().map(|g| (g.kind, &g.text[..], g.cut)).collect();
            assert_eq!(got, [(b'D', &b""[..], false), (b'C', b"x\0", false)]);
        }
    }
    #[test]
    fn startup() {
        let s = |b: &[u8]| Startup::parse([&[0; 8], b].concat().into()).map(|s| s.user);
        assert_eq!(s(b"database\0user\0user\0joe\0\0").as_deref(), Some("joe"));
        assert_eq!(s(b"database\0x\0\0"), None);
        assert_eq!(s(b"user\0\0\0"), None);
        assert_eq!(s(b""), None);
        let p = Startup::parse(b"00000000user\0joe\0database\0\0options\0-c a=b\0\0".to_vec().into()).unwrap();
        assert_eq!((p.database(), p.get("options")), ("joe", Some("-c a=b")));
        assert_eq!(parse_error(&fatal("28000", "no")), ("28000".into(), "no".into()));
    }
}
