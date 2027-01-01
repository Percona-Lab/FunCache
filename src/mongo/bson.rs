//! Just enough BSON: walk through documents without copying, and build small ones.

pub const DOUBLE: u8 = 1;
pub const STRING: u8 = 2;
pub const DOC: u8 = 3;
pub const ARRAY: u8 = 4;
pub const BINARY: u8 = 5;
pub const BOOL: u8 = 8;
pub const INT32: u8 = 16;
pub const INT64: u8 = 18;

#[derive(Clone, Copy, Debug)]
pub struct Elem<'a> {
    pub t: u8,
    pub key: &'a [u8],
    pub val: &'a [u8],
    /// Type, key and value.
    pub raw: &'a [u8],
}

fn len(b: &[u8]) -> Option<usize> {
    usize::try_from(i32::from_le_bytes(b.get(..4)?.try_into().unwrap())).ok()
}

fn size(t: u8, b: &[u8]) -> Option<usize> {
    let cstr = |b: &[u8]| b.iter().position(|c| *c == 0).map(|n| n + 1);
    Some(match t {
        DOUBLE | 9 | 17 | INT64 => 8,
        STRING | 13 | 14 => 4 + len(b).filter(|n| *n > 0)?,
        DOC | ARRAY | 15 => len(b).filter(|n| *n >= 5)?,
        BINARY => 5 + len(b)?,
        6 | 10 | 127 | 255 => 0,
        7 => 12,
        BOOL => 1,
        11 => {
            let n = cstr(b)?;
            n + cstr(&b[n..])?
        }
        12 => 16 + len(b)?,
        INT32 => 4,
        19 => 16,
        _ => return None,
    })
}

/// The elements of a document or array.
pub struct Elems<'a> {
    rest: &'a [u8],
    /// Something is wrong, and what follows is not known.
    pub bad: bool,
}
impl<'a> Iterator for Elems<'a> {
    type Item = Elem<'a>;
    fn next(&mut self) -> Option<Elem<'a>> {
        let b = self.rest;
        let (t, rest) = b.split_first()?;
        let e = rest.iter().position(|c| *c == 0).and_then(|k| {
            let from = k + 2;
            let end = from + size(*t, &b[from..])?;
            Some((Elem { t: *t, key: &rest[..k], val: b.get(from..end)?, raw: &b[..end] }, end))
        });
        match e {
            Some((e, end)) => {
                self.rest = &b[end..];
                Some(e)
            }
            None => {
                (self.rest, self.bad) = (&[], true);
                None
            }
        }
    }
}

pub fn elems(doc: &[u8]) -> Elems<'_> {
    match len(doc) {
        Some(n) if n >= 5 && n == doc.len() && doc[n - 1] == 0 => Elems { rest: &doc[4..n - 1], bad: false },
        _ => Elems { rest: &[], bad: true },
    }
}
/// Is the structure of the first level intact?
pub fn sound(doc: &[u8]) -> bool {
    let mut e = elems(doc);
    e.by_ref().for_each(drop);
    !e.bad
}
pub fn get<'a>(doc: &'a [u8], key: &str) -> Option<Elem<'a>> {
    elems(doc).find(|e| e.key == key.as_bytes())
}
/// Documents one after the other.
pub fn docs(mut b: &[u8]) -> impl Iterator<Item = &[u8]> {
    std::iter::from_fn(move || {
        let (d, rest) = b.split_at_checked(len(b).filter(|n| *n >= 5)?)?;
        b = rest;
        Some(d)
    })
}

impl<'a> Elem<'a> {
    pub fn str(&self) -> Option<&'a str> {
        (self.t == STRING).then(|| std::str::from_utf8(&self.val[4..self.val.len() - 1]).ok()).flatten()
    }
    pub fn doc(&self) -> Option<&'a [u8]> {
        (self.t == DOC).then_some(self.val)
    }
    pub fn array(&self) -> Option<&'a [u8]> {
        (self.t == ARRAY).then_some(self.val)
    }
    pub fn int(&self) -> Option<i64> {
        Some(match self.t {
            INT32 => i32::from_le_bytes(self.val.try_into().unwrap()) as i64,
            INT64 => i64::from_le_bytes(self.val.try_into().unwrap()),
            DOUBLE => f64::from_le_bytes(self.val.try_into().unwrap()) as i64,
            _ => return None,
        })
    }
    /// As the server understands options: numbers other than 0 are true.
    pub fn yes(&self) -> bool {
        if self.t == BOOL { self.val[0] != 0 } else { self.int().is_some_and(|n| n != 0) }
    }
    pub fn binary(&self) -> Option<&'a [u8]> {
        (self.t == BINARY).then(|| &self.val[5..])
    }
}

/// As text, for people. Not more than about `max` characters.
pub fn show(doc: &[u8], max: usize) -> String {
    fn put(out: &mut String, doc: &[u8], array: bool, max: usize, depth: u8) {
        out.push(if array { '[' } else { '{' });
        for (i, e) in elems(doc).enumerate() {
            if out.len() > max || depth > 50 {
                out.push_str(" ...");
                break;
            }
            out.push_str(if i > 0 { ", " } else { "" });
            if !array {
                out.push_str(&format!("{}: ", String::from_utf8_lossy(e.key)));
            }
            let hex = |b: &[u8]| b.iter().take(100).map(|b| format!("{b:02x}")).collect::<String>();
            match e.t {
                DOC | ARRAY => put(out, e.val, e.t == ARRAY, max, depth + 1),
                STRING => {
                    let s = String::from_utf8_lossy(&e.val[4..e.val.len() - 1]);
                    out.push_str(&format!("{:?}", s.chars().take(max).collect::<String>()));
                }
                DOUBLE => out.push_str(&format!("{:?}", f64::from_le_bytes(e.val.try_into().unwrap()))),
                INT32 | INT64 => out.push_str(&e.int().unwrap_or(0).to_string()),
                BOOL => out.push_str(if e.yes() { "true" } else { "false" }),
                10 => out.push_str("null"),
                7 => out.push_str(&format!("ObjectId(\"{}\")", hex(e.val))),
                9 => out.push_str(&format!("new Date({})", i64::from_le_bytes(e.val.try_into().unwrap()))),
                t => out.push_str(&format!("<type {t}: {}>", hex(e.val))),
            }
        }
        out.push(if array { ']' } else { '}' });
    }
    let mut out = String::new();
    put(&mut out, doc, false, max, 0);
    out
}

pub struct Build(Vec<u8>);
impl Default for Build {
    fn default() -> Self {
        Build(vec![0; 4])
    }
}
impl Build {
    fn put(mut self, t: u8, key: &str, val: &[&[u8]]) -> Self {
        self.0.push(t);
        self.0.extend_from_slice(key.as_bytes());
        self.0.push(0);
        val.iter().for_each(|v| self.0.extend_from_slice(v));
        self
    }
    pub fn str(self, key: &str, v: &str) -> Self {
        self.put(STRING, key, &[&(v.len() as i32 + 1).to_le_bytes(), v.as_bytes(), b"\0"])
    }
    pub fn int(self, key: &str, v: i32) -> Self {
        self.put(INT32, key, &[&v.to_le_bytes()])
    }
    pub fn long(self, key: &str, v: i64) -> Self {
        self.put(INT64, key, &[&v.to_le_bytes()])
    }
    pub fn double(self, key: &str, v: f64) -> Self {
        self.put(DOUBLE, key, &[&v.to_le_bytes()])
    }
    pub fn bool(self, key: &str, v: bool) -> Self {
        self.put(BOOL, key, &[&[v as u8]])
    }
    pub fn binary(self, key: &str, v: &[u8]) -> Self {
        self.put(BINARY, key, &[&(v.len() as i32).to_le_bytes(), &[0], v])
    }
    /// 12 bytes.
    pub fn object_id(self, key: &str, v: &[u8]) -> Self {
        self.put(7, key, &[v])
    }
    pub fn doc(self, key: &str, v: &[u8]) -> Self {
        self.put(DOC, key, &[v])
    }
    pub fn array(self, key: &str, v: impl Iterator<Item = i64>) -> Self {
        let b = v.enumerate().fold(Build::default(), |b, (i, v)| b.long(&i.to_string(), v)).end();
        self.put(ARRAY, key, &[&b])
    }
    /// An element as it is in another document.
    pub fn raw(mut self, raw: &[u8]) -> Self {
        self.0.extend_from_slice(raw);
        self
    }
    pub fn end(mut self) -> Vec<u8> {
        self.0.push(0);
        let n = self.0.len() as i32;
        self.0[..4].copy_from_slice(&n.to_le_bytes());
        self.0
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn walk() {
        let inner = Build::default().int("x", 7).end();
        let d = Build::default().str("find", "items").doc("filter", &inner).long("n", 1 << 40).bool("b", true).end();
        assert!(sound(&d));
        assert_eq!(get(&d, "find").unwrap().str(), Some("items"));
        assert_eq!(get(get(&d, "filter").unwrap().doc().unwrap(), "x").unwrap().int(), Some(7));
        assert_eq!(get(&d, "n").unwrap().int(), Some(1 << 40));
        assert!(get(&d, "b").unwrap().yes() && get(&d, "c").is_none());
        // Whatever is cut off or changed: never a panic.
        for n in 0..d.len() {
            assert!(!sound(&d[..n]));
            for v in [0, 1, 0x7f, 0xff] {
                let mut x = d.clone();
                x[n] = v;
                for e in elems(&x) {
                    let _ = (e.str(), e.int(), e.yes(), e.binary(), e.doc().map(sound));
                }
            }
        }
        assert_eq!(docs(&[&d[..], &inner].concat()).count(), 2);
    }
}
