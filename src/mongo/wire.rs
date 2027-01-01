//! Messages. All integers are little-endian.

use super::bson::{self, Build};
use crate::mysql::wire::Conn;
use bytes::Bytes;
use std::io;

const REPLY: i32 = 1;
const QUERY: i32 = 2004;
const COMPRESSED: i32 = 2012;
const MSG: i32 = 2013;
pub const HEAD: usize = 16;
/// A little more than servers accept, so that they say what they think of it.
const MAX: usize = (48 << 20) + (64 << 10);

const CHECKSUM: u32 = 1;
/// The sender does not expect an answer.
pub const MORE: u32 = 2;
/// The client would take several answers to one request.
const EXHAUST: u32 = 1 << 16;

pub fn i32_at(b: &[u8], at: usize) -> i32 {
    b.get(at..at + 4).map_or(0, |b| i32::from_le_bytes(b.try_into().unwrap()))
}

/// The length of the next message, if the start of it is there.
pub fn length(b: &[u8]) -> io::Result<Option<usize>> {
    if b.len() < 4 {
        return Ok(None);
    }
    let n = i32_at(b, 0) as usize;
    if (HEAD..=MAX).contains(&n) { Ok(Some(n)) } else { Err(io::Error::other("no message of MongoDB")) }
}

/// The next complete message. Cancel-safe.
pub async fn message(c: &mut Conn) -> io::Result<Option<Bytes>> {
    loop {
        if let Some(n) = length(&c.rbuf)?.filter(|n| *n <= c.rbuf.len()) {
            return Ok(Some(c.rbuf.split_to(n).freeze()));
        }
        if c.fill().await? == 0 {
            return if c.rbuf.is_empty() { Ok(None) } else { Err(io::ErrorKind::UnexpectedEof.into()) };
        }
    }
}

/// A command, or the answer to one.
#[derive(Clone, Debug, Default)]
pub struct Msg {
    pub raw: Bytes,
    pub id: i32,
    pub flags: u32,
    pub body: Bytes,
    /// Lists of documents beside the body: what is to be written. Name and documents.
    pub lists: Vec<(Bytes, Bytes)>,
    /// The old form that drivers use for the first message, and the database in it.
    pub old: Option<String>,
}

impl Msg {
    pub fn parse(raw: Bytes) -> Result<Msg, &'static str> {
        let id = i32_at(&raw, 4);
        let flags = i32_at(&raw, HEAD) as u32;
        let bad = "malformed message";
        match i32_at(&raw, 12) {
            MSG => {
                let end = raw.len().checked_sub(if flags & CHECKSUM != 0 { 4 } else { 0 }).ok_or(bad)?;
                let mut m = Msg { raw: raw.clone(), id, flags, ..Default::default() };
                let mut at = HEAD + 4;
                while at < end {
                    let n = i32_at(&raw, at + 1) as usize;
                    let part = raw.get(at + 1..).and_then(|b| b.get(..n)).filter(|_| n >= 5 && at + 1 + n <= end);
                    let part = raw.slice_ref(part.ok_or(bad)?);
                    match raw[at] {
                        0 if m.body.is_empty() => m.body = part,
                        1 => {
                            let k = part[4..].iter().position(|c| *c == 0).ok_or(bad)?;
                            m.lists.push((part.slice(4..4 + k), part.slice(5 + k..)));
                        }
                        _ => return Err(bad),
                    }
                    at += 1 + n;
                }
                if bson::sound(&m.body) { Ok(m) } else { Err(bad) }
            }
            QUERY => {
                let k = raw.get(HEAD + 4..).and_then(|b| b.iter().position(|c| *c == 0)).ok_or(bad)?;
                let name = std::str::from_utf8(&raw[HEAD + 4..HEAD + 4 + k]).map_err(|_| bad)?;
                let db = name.strip_suffix(".$cmd").ok_or("FunCache supports only the protocol since MongoDB 3.6")?;
                let at = HEAD + 4 + k + 1 + 8;
                let n = i32_at(&raw, at) as usize;
                let body = raw.slice_ref(raw.get(at..).and_then(|b| b.get(..n)).ok_or(bad)?);
                if !bson::sound(&body) {
                    return Err(bad);
                }
                Ok(Msg { old: Some(db.into()), id, body, raw, ..Default::default() })
            }
            REPLY => {
                let body = raw.slice_ref(raw.get(HEAD + 20..).ok_or(bad)?);
                if bson::sound(&body) { Ok(Msg { id, body, raw, ..Default::default() }) } else { Err(bad) }
            }
            COMPRESSED => Err("compression was not agreed upon"),
            _ => Err("FunCache supports only the protocol since MongoDB 3.6"),
        }
    }
    /// Does the client wait for an answer?
    pub fn wants_answer(&self) -> bool {
        self.flags & MORE == 0
    }
    pub fn get(&self, key: &str) -> Option<bson::Elem<'_>> {
        bson::get(&self.body, key)
    }
    /// The command, which is the name of the first element.
    pub fn command(&self) -> bson::Elem<'_> {
        bson::elems(&self.body).next().unwrap_or(bson::Elem { t: 10, key: b"", val: b"", raw: b"" })
    }
    pub fn db(&self) -> &str {
        self.old.as_deref().or_else(|| self.get("$db")?.str()).unwrap_or("")
    }
    /// Does it ask for something that this proxy does not do?
    pub fn special(&self) -> bool {
        self.flags & (EXHAUST | CHECKSUM) != 0
    }
    /// The same command with this body, for the server.
    pub fn with(&self, body: &[u8]) -> Bytes {
        if let Some(db) = &self.old {
            let mut b = vec![0; HEAD];
            b.extend(self.raw[HEAD..HEAD + 4].iter().chain(db.as_bytes()).chain(b".$cmd\0"));
            b.extend([0i32, -1].iter().flat_map(|n| n.to_le_bytes()));
            return finish(b, body, self.id, 0, QUERY);
        }
        let mut b = vec![0; HEAD];
        b.extend((self.flags & !(EXHAUST | CHECKSUM)).to_le_bytes());
        for (name, docs) in &self.lists {
            b.push(1);
            b.extend((4 + name.len() as i32 + 1 + docs.len() as i32).to_le_bytes());
            b.extend(name.iter().chain(b"\0").chain(docs));
        }
        b.push(0);
        finish(b, body, self.id, 0, MSG)
    }
    /// An answer to it.
    pub fn answer(&self, body: &[u8]) -> Vec<u8> {
        let mut b = Vec::with_capacity(HEAD + 20 + body.len());
        b.resize(HEAD, 0);
        if self.old.is_some() {
            // Flags: awaitData. Cursor, start; one document.
            b.extend(8i32.to_le_bytes().iter().chain(&[0; 12]).chain(&1i32.to_le_bytes()));
            finish(b, body, 0, self.id, REPLY).into()
        } else {
            b.extend([0; 5]);
            finish(b, body, 0, self.id, MSG).into()
        }
    }
}

fn finish(mut b: Vec<u8>, body: &[u8], id: i32, to: i32, op: i32) -> Bytes {
    b.extend_from_slice(body);
    let n = b.len() as i32;
    for (at, v) in [n, id, to, op].into_iter().enumerate() {
        b[at * 4..at * 4 + 4].copy_from_slice(&v.to_le_bytes());
    }
    b.into()
}

/// A command of our own.
pub fn request(id: i32, body: &[u8]) -> Bytes {
    Msg { id, ..Default::default() }.with(body)
}

pub fn failure(code: i32, name: &str, text: &str) -> Vec<u8> {
    Build::default().double("ok", 0.0).str("errmsg", text).int("code", code).str("codeName", name).end()
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn there_and_back() {
        let body = Build::default().str("insert", "x").str("$db", "shop").end();
        let docs = [body.clone(), body.clone()].concat();
        let m = Msg {
            id: 7,
            flags: EXHAUST | MORE,
            lists: vec![(Bytes::from_static(b"documents"), docs.clone().into())],
            ..Default::default()
        };
        let raw = m.with(&body);
        assert_eq!(length(&raw).unwrap(), Some(raw.len()));
        let p = Msg::parse(raw.clone()).unwrap();
        assert_eq!((p.id, p.flags, p.db(), p.command().str()), (7, MORE, "shop", Some("x")));
        assert_eq!((&p.lists[0].0[..], &p.lists[0].1[..]), (&b"documents"[..], &docs[..]));
        assert!(!p.wants_answer() && !p.special());
        let a = Msg::parse(p.answer(&failure(13, "Unauthorized", "no")).into()).unwrap();
        assert_eq!((a.get("code").unwrap().int(), i32_at(&a.raw, 8)), (Some(13), 7));
        for n in 0..raw.len() {
            let _ = Msg::parse(raw.slice(..n));
            let mut x = raw.to_vec();
            x[n] ^= 0xff;
            let _ = Msg::parse(x.into());
        }
        let old = Msg { id: 3, old: Some("admin".into()), raw: vec![0; 20].into(), ..Default::default() };
        let p = Msg::parse(old.with(&body)).unwrap();
        assert_eq!((p.db(), p.old.is_some()), ("admin", true));
        assert_eq!(&Msg::parse(p.answer(&body).into()).unwrap().body[..], &body[..]);
    }
}
