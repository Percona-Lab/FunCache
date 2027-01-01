//! Row events of the binary log, as far as needed to know which rows changed: the values of the primary key.

use crate::keys::{Class, Value, int_le, of_row};
use crate::mysql::wire::get_lenenc;
use std::collections::HashSet;
use std::sync::Arc;

/// Columns of a table as the log describes them. Empty if it was not understood.
#[derive(Debug, Default)]
pub struct Layout {
    columns: Vec<(u8, [u8; 2])>,
}

/// The primary key of a table as the server describes it.
#[derive(Debug, PartialEq)]
pub struct Primary {
    /// Number of columns of the table.
    pub width: usize,
    /// Position in the table, class and sign of each column.
    pub parts: Vec<(usize, Class, bool)>,
    /// See `keys::describe`.
    pub desc: Arc<str>,
}

/// How values of a column can be compared. None = not supported.
pub fn class_of(kind: &str, charset: &str) -> Option<Class> {
    Some(match kind.to_lowercase().as_str() {
        "tinyint" | "smallint" | "mediumint" | "int" | "bigint" => Class::Int,
        // In these, ASCII is ASCII, and other characters have bytes above it.
        "char" | "varchar" if matches!(charset, "utf8mb4" | "utf8mb3" | "utf8" | "latin1" | "ascii") => Class::Text,
        "binary" | "varbinary" => Class::Bytes,
        _ => return None,
    })
}

impl Layout {
    /// `b`: what follows the name of the table.
    pub fn read(mut b: &[u8]) -> Option<Self> {
        let n = get_lenenc(&mut b)? as usize;
        let types = b.get(..n)?;
        b = &b[n..];
        let len = get_lenenc(&mut b)? as usize;
        let mut meta = b.get(..len)?;
        let mut columns = vec![];
        for t in types {
            let size = match t {
                4 | 5 | 17..=19 | 140 | 242 | 245 | 249..=252 | 255 => 1,
                15 | 16 | 141 | 246..=248 | 253 | 254 => 2,
                1..=3 | 6..=14 => 0,
                _ => return None,
            };
            let m = meta.get(..size)?;
            meta = &meta[size..];
            columns.push((*t, [m.first().copied().unwrap_or(0), m.get(1).copied().unwrap_or(0)]));
        }
        meta.is_empty().then_some(Layout { columns })
    }
}

/// The value of a column, without its length, and what follows it.
fn cut(kind: u8, m: [u8; 2], b: &[u8]) -> Option<(&[u8], &[u8])> {
    let fraction = |m: u8| (m as usize).div_ceil(2);
    // (Bytes that hold the length, length)
    let (prefix, len) = match kind {
        1 | 13 => (0, 1),
        2 => (0, 2),
        9 | 10 | 11 | 14 => (0, 3),
        3 | 4 | 7 => (0, 4),
        5 | 8 | 12 => (0, 8),
        6 => (0, 0),
        17 => (0, 4 + fraction(m[0])),
        18 => (0, 5 + fraction(m[0])),
        19 => (0, 3 + fraction(m[0])),
        15 | 141 | 253 => (if u16::from_le_bytes(m) < 256 { 1 } else { 2 }, 0),
        16 => (0, m[1] as usize + (m[0] > 0) as usize),
        140 | 242 | 245 | 249..=252 | 255 if (1..=4).contains(&m[0]) => (m[0] as usize, 0),
        246 => {
            let digits = |n: u8| n as usize / 9 * 4 + [0, 1, 1, 2, 2, 3, 3, 4, 4][n as usize % 9];
            (0, digits(m[0].checked_sub(m[1])?) + digits(m[1]))
        }
        247 | 248 => (0, m[1] as usize),
        // The type and some bits of the length share a byte.
        254 => match m[0] {
            247 | 248 => (0, m[1] as usize),
            t if t & 0x30 != 0x30 => (if (t & 0x30 ^ 0x30) as usize * 16 + m[1] as usize > 255 { 2 } else { 1 }, 0),
            _ => (1, 0),
        },
        _ => return None,
    };
    let len = match prefix {
        0 => len,
        n => b.get(..n)?.iter().rev().fold(0, |v, x| v << 8 | *x as usize),
    };
    Some((b.get(prefix..prefix + len)?, &b[prefix + len..]))
}

/// One row: the values of the key that it has. Moves on to the next one.
fn row(b: &mut &[u8], t: &Layout, k: &Primary, present: &[u8]) -> Option<Vec<Option<Value>>> {
    let has = |i: usize| present[i / 8] >> (i % 8) & 1 == 1;
    let nulls = b.get(..(0..k.width).filter(|i| has(*i)).count().div_ceil(8))?;
    *b = &b[nulls.len()..];
    let (mut out, mut n) = (vec![None; k.parts.len()], 0);
    for (i, (kind, meta)) in t.columns.iter().enumerate().filter(|(i, _)| has(*i)) {
        let null = nulls[n / 8] >> (n % 8) & 1 == 1;
        n += 1;
        if null {
            continue;
        }
        let (v, rest) = cut(*kind, *meta, b)?;
        *b = rest;
        for (j, (at, class, unsigned)) in k.parts.iter().enumerate() {
            if *at == i {
                out[j] = Some(match (class, kind) {
                    (Class::Int, 1..=3 | 8 | 9) => Value::Int(int_le(v, *unsigned)),
                    (Class::Text | Class::Bytes, 15 | 254) => Value::Bytes(v.into()),
                    _ => return None,
                });
            }
        }
    }
    Some(out)
}

/// Add the keys of all rows in an event, before and after the change. None = not clear: any row may have changed.
/// `b`: the event without its header.
pub fn changed(kind: u8, b: &[u8], t: &Layout, k: &Primary, out: &mut HashSet<u64>) -> Option<()> {
    let mut rest = match kind {
        23..=25 => b.get(8..)?,
        30..=32 => b.get(8 + u16::from_le_bytes(b.get(8..10)?.try_into().ok()?) as usize..)?,
        _ => return None,
    };
    let width = get_lenenc(&mut rest)? as usize;
    if width != k.width || width != t.columns.len() {
        return None;
    }
    let mut map = || {
        let m = rest.get(..width.div_ceil(8))?;
        rest = &rest[m.len()..];
        Some(m)
    };
    let update = matches!(kind, 24 | 31);
    let first = map()?;
    let second = if update { Some(map()?) } else { None };
    let mut hashes = vec![];
    let mut add = |v: &[Option<Value>]| {
        let v: Option<Vec<_>> = k.parts.iter().zip(v).map(|(p, v)| Some((p.1, v.clone()?))).collect();
        of_row(&v?, &mut hashes)
    };
    while !rest.is_empty() {
        let before = row(&mut rest, t, k, first)?;
        add(&before)?;
        if let Some(m) = second {
            // With binlog_row_image = MINIMAL: only the columns that changed.
            let mut after = row(&mut rest, t, k, m)?;
            after.iter_mut().zip(&before).for_each(|(a, b)| {
                if a.is_none() {
                    a.clone_from(b);
                }
            });
            if after != before {
                add(&after)?;
            }
        }
    }
    out.extend(hashes);
    Some(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key() -> Primary {
        Primary { width: 4, parts: vec![(1, Class::Int, false)], desc: "m;i.id".into() }
    }
    fn hash(n: i128) -> u64 {
        let mut v = vec![];
        of_row(&[(Class::Int, Value::Int(n))], &mut v).unwrap();
        v[0]
    }

    /// (varchar(300), int, decimal(10,2), char(5)), maybe with a part of the columns.
    #[test]
    fn rows_of_an_event() {
        let t = Layout::read(&[4, 15, 3, 246, 254, 6, 44, 1, 10, 2, 254, 20, 0]).unwrap();
        let k = key();
        let go = |kind, b: &[u8]| {
            let mut out = HashSet::new();
            changed(kind, b, &t, &k, &mut out).map(|_| out)
        };
        let set = |v: &[i128]| Some(v.iter().map(|n| hash(*n)).collect::<HashSet<_>>());
        let head = [5, 0, 0, 0, 0, 0, 1, 0, 2, 0];
        let one = |id: i32| {
            [&[0, 3, 0, b'a', b'b', b'c'][..], &id.to_le_bytes(), &[1, 2, 3, 4, 5], &[2, b'x', b'y']].concat()
        };
        let insert = [&head[..], &[4, 0xff], &one(7), &one(-1)].concat();
        assert_eq!(go(30, &insert), set(&[7, -1]));
        assert_eq!(go(32, &insert), set(&[7, -1]));
        // The old format has no extra data.
        assert_eq!(go(23, &[&head[..8], &[4, 0xff], &one(7)].concat()), set(&[7]));
        // NULL in the last column, and a changed key.
        let update = [&head[..], &[4, 0xff, 0xff], &one(7), &[0b1001], &8i32.to_le_bytes(), &[0; 5]].concat();
        assert_eq!(go(31, &update), set(&[7, 8]));
        // MINIMAL: the key before, the last column after; then the key as well.
        let small = [&head[..], &[4, 0b10, 0b1000], &[0], &9i32.to_le_bytes(), &[0, 1, b'z']].concat();
        assert_eq!(go(31, &small), set(&[9]));
        let small = [&head[..], &[4, 0b10, 0b10], &[0], &9i32.to_le_bytes(), &[0], &3i32.to_le_bytes()].concat();
        assert_eq!(go(31, &small), set(&[9, 3]));
        // Without the key, with something left over, too short, and with a different number of columns.
        assert_eq!(go(30, &[&head[..], &[4, 0b1], &[0, 1, 0, b'a']].concat()), None);
        assert_eq!(go(30, &[&insert[..], &[0]].concat()), None);
        assert_eq!(go(30, &insert[..insert.len() - 1]), None);
        assert_eq!(go(30, &[&head[..], &[5, 0xff], &one(7)].concat()), None);
        assert_eq!(go(39, &insert), None);
        assert!(Layout::read(&[1, 200, 0]).is_none() && Layout::read(&[]).is_none());
    }
}
