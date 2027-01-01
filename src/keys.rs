//! Queries about single rows: which values of a primary key a statement asks for.
//!
//! The log of the database has the rows that changed. With their keys, only results about these rows have to end, and not
//! all results of the table. Both sides turn the values of the key into a hash: the same value must give the same hash,
//! however it is written. Different values may give the same one, then a result ends for nothing.
//!
//! Whatever is not clear makes the query one about the whole table: this is always right, only less precise.

use crate::sql::{Scan, T, Tok, kw_call, word_eq};
use std::collections::{BTreeMap, HashSet};
use xxhash_rust::xxh3::Xxh3;

/// So many changed rows are remembered for a table. What is older counts as changed.
pub const MAX_KEYS: usize = 10_000;
/// The most columns of a key that are used.
const MAX_COLUMNS: usize = 4;
/// The most keys of one query.
const MAX_ASKED: usize = 1_000;

/// A stored command, if it may be about single rows or documents.
#[derive(Clone, Copy)]
pub struct Pin<'a> {
    pub sql: &'a [u8],
    /// Parameters, as in `Cmd::Stmt`.
    pub exec: Option<&'a [u8]>,
    /// What the session has set.
    pub set: &'a [String],
}
impl Pin<'_> {
    /// MySQL: does the server take strings as they come? It converts them if the character set of the client is not that
    /// of the connection. After the login and SET NAMES, they are the same.
    fn as_sent(&self) -> bool {
        self.set.iter().all(|s| {
            let s = s.to_lowercase();
            let parts = ["character", "charset", "collation_connection"];
            !parts.iter().any(|p| s.contains(p))
        })
    }
}

/// How values of a column are compared.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    Int,
    /// Text. Only of printable ASCII, without regard to case and spaces at the end: no collation tells fewer apart.
    Text,
    /// MySQL: bytes, without zeros at the end.
    Bytes,
    Uuid,
}
impl Class {
    fn code(self) -> char {
        match self {
            Class::Int => 'i',
            Class::Text => 's',
            Class::Bytes => 'b',
            Class::Uuid => 'u',
        }
    }
    fn of(c: u8) -> Option<Self> {
        Some(match c {
            b'i' => Class::Int,
            b's' => Class::Text,
            b'b' => Class::Bytes,
            b'u' => Class::Uuid,
            _ => return None,
        })
    }
}

/// One value of a key.
#[derive(Clone, Debug, PartialEq)]
pub enum Value {
    Int(i128),
    Text(Vec<u8>),
    Bytes(Vec<u8>),
}
impl Value {
    /// As it goes into the hash. None = not clear how the database would compare it.
    fn canon(&self, c: Class) -> Option<Vec<u8>> {
        match (c, self) {
            (Class::Int, Value::Int(n)) => Some(n.to_le_bytes().into()),
            (Class::Int, Value::Text(t)) => {
                let digits = t.strip_prefix(b"-").unwrap_or(t);
                if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
                    return None;
                }
                let n: i128 = std::str::from_utf8(t).ok()?.parse().ok()?;
                // MySQL may compare strings with numbers as floating point.
                (n.unsigned_abs() < 1 << 53).then(|| n.to_le_bytes().into())
            }
            (Class::Text, Value::Text(t) | Value::Bytes(t)) => {
                let t = t.trim_ascii_end();
                t.iter().all(|c| (0x20..0x7f).contains(c)).then(|| t.to_ascii_lowercase())
            }
            (Class::Bytes, Value::Bytes(t)) => Some(zeros(t)),
            // In other characters, the server may have changed it.
            (Class::Bytes, Value::Text(t)) => t.is_ascii().then(|| zeros(t)),
            (Class::Uuid, Value::Bytes(t)) => (t.len() == 16).then(|| t.clone()),
            (Class::Uuid, Value::Text(t)) => uuid(t),
            _ => None,
        }
    }
}
fn zeros(t: &[u8]) -> Vec<u8> {
    t[..t.iter().rposition(|c| *c != 0).map_or(0, |p| p + 1)].into()
}
fn uuid(t: &[u8]) -> Option<Vec<u8>> {
    let hex: Vec<u8> = t.iter().copied().filter(|c| *c != b'-').collect();
    (hex.len() == 32).then(|| unhex(&hex))?
}
fn unhex(t: &[u8]) -> Option<Vec<u8>> {
    let d = |c: u8| (c as char).to_digit(16).map(|d| d as u8);
    if t.len() % 2 != 0 {
        return None;
    }
    t.chunks(2).map(|p| Some(d(p[0])? << 4 | d(p[1])?)).collect()
}

/// The key of a table: `m;i.tenant;i.id`, first the dialect.
pub fn describe(mysql: bool, columns: &[(Class, &str)]) -> Option<String> {
    let mut out = String::from(if mysql { "m" } else { "p" });
    for (c, name) in columns.iter().take(MAX_COLUMNS) {
        // Others could not be told apart from what separates them.
        if name.is_empty() || !name.bytes().all(|c| c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$')) {
            break;
        }
        out += &format!(";{}.{}", c.code(), if mysql { name.to_lowercase() } else { name.to_string() });
    }
    (out.len() > 1).then_some(out)
}
fn columns(desc: &str) -> Option<Vec<(Class, &str)>> {
    desc.split(';').skip(1).map(|c| Some((Class::of(*c.as_bytes().first()?)?, c.get(2..)?))).collect()
}

fn add(h: &mut Xxh3, v: &[u8]) {
    h.update(&(v.len() as u32).to_le_bytes());
    h.update(v);
}

/// The hashes of a row: of the first column of its key, of the first two, and so on. None = not clear.
pub fn of_row(desc: &[(Class, Value)], out: &mut Vec<u64>) -> Option<()> {
    let mut h = Xxh3::new();
    for (c, v) in desc {
        add(&mut h, &v.canon(*c)?);
        out.push(h.digest());
    }
    Some(())
}

/// Changed rows of one table.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Keys {
    pub desc: std::sync::Arc<str>,
    pub set: HashSet<u64>,
}

/// Tables of which only some rows have changed. Those that are not here have changed as a whole.
pub type Rows = BTreeMap<String, Keys>;

/// Add changes of a table. `first`: nothing was known to have changed in it before.
pub fn merge(all: &mut Rows, table: &str, first: bool, keys: Option<Keys>) {
    let Some(k) = keys else { return drop(all.remove(table)) };
    if first {
        all.insert(table.into(), k);
    } else if let Some(old) = all.get_mut(table) {
        let same = old.desc == k.desc;
        old.set.extend(k.set);
        if !same || old.set.len() > MAX_KEYS {
            all.remove(table);
        }
    }
}

/// Where a value comes from.
#[derive(Debug)]
enum Source {
    Value(Value),
    /// Parameter with this number, from 0.
    Param(usize),
    /// PostgreSQL: all elements of an array in a parameter.
    Each(usize),
}
/// `column = value` or `column in (values)`, which has to be true for every row that is read.
struct Fixed {
    column: String,
    values: Vec<Source>,
}

struct Look<'a> {
    sql: &'a [u8],
    mysql: bool,
    /// The whole statement.
    all: &'a [Tok],
}

/// Does a pattern read one table, and only rows with values that it names?
pub fn pinned(sql: &[u8], sc: &Scan, mysql: bool) -> bool {
    !sc.broken && !fixed(sql, &sc.toks, mysql).is_empty()
}

/// Functions of MySQL that read nothing. Others could be stored ones, which may read any row.
const PLAIN: &[&str] = &[
    "abs",
    "adddate",
    "any_value",
    "avg",
    "bin_to_uuid",
    "cast",
    "ceil",
    "ceiling",
    "char",
    "char_length",
    "coalesce",
    "concat",
    "concat_ws",
    "convert",
    "count",
    "crc32",
    "curdate",
    "date",
    "date_add",
    "date_format",
    "date_sub",
    "datediff",
    "day",
    "dayofweek",
    "field",
    "find_in_set",
    "floor",
    "format",
    "from_base64",
    "from_unixtime",
    "greatest",
    "group_concat",
    "hex",
    "hour",
    "if",
    "ifnull",
    "instr",
    "isnull",
    "json_array",
    "json_arrayagg",
    "json_contains",
    "json_extract",
    "json_length",
    "json_object",
    "json_objectagg",
    "json_unquote",
    "json_value",
    "lag",
    "last_day",
    "lead",
    "least",
    "left",
    "length",
    "locate",
    "lower",
    "lpad",
    "max",
    "md5",
    "min",
    "minute",
    "mod",
    "month",
    "now",
    "nullif",
    "power",
    "quarter",
    "rand",
    "rank",
    "repeat",
    "replace",
    "reverse",
    "right",
    "round",
    "row_number",
    "rpad",
    "second",
    "sha1",
    "sha2",
    "sqrt",
    "st_asbinary",
    "st_asgeojson",
    "st_astext",
    "st_distance_sphere",
    "st_x",
    "st_y",
    "std",
    "str_to_date",
    "strcmp",
    "substr",
    "substring",
    "substring_index",
    "sum",
    "sysdate",
    "time",
    "time_to_sec",
    "timestamp",
    "timestampdiff",
    "to_base64",
    "trim",
    "truncate",
    "uncompress",
    "unhex",
    "unix_timestamp",
    "upper",
    "utc_timestamp",
    "uuid",
    "variance",
    "week",
    "weekday",
    "year",
];
/// Words with a parenthesis behind them that are no functions.
const NO_CALL: &[&str] = &[
    "and", "as", "between", "by", "decimal", "distinct", "else", "char", "from", "in", "like", "not", "on", "or",
    "over", "select", "signed", "then", "unsigned", "varchar", "when", "where", "xor", "any",
];

fn fixed(sql: &[u8], toks: &[Tok], mysql: bool) -> Vec<Fixed> {
    let mut out = vec![];
    let word = |t: &Tok, w: &[&str]| w.iter().any(|w| word_eq(sql, t, w));
    if !toks.first().is_some_and(|t| word(t, &["select"])) {
        return out;
    }
    let dot = |i: usize| i > 0 && toks[i - 1].t == T::P(b'.');
    let (mut depth, mut from, mut from_end, mut end) = (0, None, None, toks.len());
    for (i, t) in toks.iter().enumerate() {
        match t.t {
            T::P(b'(') => depth += 1,
            T::P(b')') => depth -= 1,
            T::P(b';') => return out,
            _ => {}
        }
        // Tables between FROM and WHERE: more than one, or something else than a table.
        if from.is_some() && from_end.is_none() && matches!(t.t, T::P(b',' | b'(' | b'{')) {
            return out;
        }
        if mysql && matches!(t.t, T::Word | T::Ident) && kw_call(toks, i) {
            let plain = t.t == T::Word && !dot(i) && (word(t, PLAIN) || word(t, NO_CALL));
            if !plain {
                return out;
            }
        }
        if t.t != T::Word || dot(i) {
            continue;
        }
        let other = ["select", "table", "join", "straight_join", "union", "intersect", "except", "minus"];
        if i > 0 && word(t, &other) {
            return out;
        }
        if depth > 0 {
            continue;
        }
        if from.is_none() && word(t, &["from"]) {
            from = Some(i);
        } else if from.is_some() && from_end.is_none() && word(t, &["where"]) {
            from_end = Some(i);
        } else if from_end.is_some()
            && end == toks.len()
            && (word(t, &["group", "order", "limit", "having", "for", "fetch"])
                || !mysql && word(t, &["offset", "window"]))
        {
            end = i;
        }
    }
    let Some(start) = from_end else { return out };
    if start + 1 < end {
        Look { sql, mysql, all: toks }.all_of(&toks[start + 1..end], &mut out);
    }
    out
}

impl Look<'_> {
    /// Conditions that are connected with AND.
    fn all_of(&self, toks: &[Tok], out: &mut Vec<Fixed>) {
        let word = |t: &Tok, w: &str| word_eq(self.sql, t, w);
        let (mut depth, mut between, mut from, mut parts) = (0, 0, 0, vec![]);
        for (i, t) in toks.iter().enumerate() {
            match t.t {
                T::P(b'(' | b'[') => depth += 1,
                T::P(b')' | b']') => depth -= 1,
                _ => {}
            }
            if depth != 0 || i > 0 && toks[i - 1].t == T::P(b'.') {
                continue;
            }
            // OR in MySQL.
            if t.t == T::P(b'|') && toks.get(i + 1).is_some_and(|n| n.t == T::P(b'|')) {
                return;
            }
            if word(t, "or") || word(t, "xor") || word(t, "case") {
                return;
            }
            if word(t, "between") {
                between += 1;
            } else if word(t, "and") {
                if between > 0 {
                    between -= 1;
                } else {
                    parts.push(&toks[from..i]);
                    from = i + 1;
                }
            }
        }
        parts.push(&toks[from..]);
        for p in parts {
            match self.inside(p) {
                Some(p) => self.all_of(p, out),
                None => out.extend(self.one(p)),
            }
        }
    }
    /// What is in parentheses, if they are around all of it.
    fn inside<'a>(&self, toks: &'a [Tok]) -> Option<&'a [Tok]> {
        let (first, last) = (toks.first()?, toks.last()?);
        if toks.len() < 3 || first.t != T::P(b'(') || last.t != T::P(b')') {
            return None;
        }
        let mut depth = 0;
        for (i, t) in toks.iter().enumerate() {
            match t.t {
                T::P(b'(') => depth += 1,
                T::P(b')') => depth -= 1,
                _ => {}
            }
            if depth == 0 && i + 1 < toks.len() {
                return None;
            }
        }
        Some(&toks[1..toks.len() - 1])
    }
    fn one(&self, toks: &[Tok]) -> Option<Fixed> {
        let eq = toks.iter().position(|t| t.t == T::P(b'='));
        if let Some(i) = eq {
            let (a, b) = (&toks[..i], &toks[i + 1..]);
            if let Some(column) = self.column(a) {
                if let Some(v) = self.any(b) {
                    return Some(Fixed { column, values: v });
                }
                return Some(Fixed { column, values: vec![self.value(b)?] });
            }
            return Some(Fixed { column: self.column(b)?, values: vec![self.value(a)?] });
        }
        let i = toks.iter().position(|t| word_eq(self.sql, t, "in"))?;
        let column = self.column(&toks[..i])?;
        let list = self.inside(&toks[i + 1..])?;
        let values = list.split(|t| t.t == T::P(b',')).map(|v| self.value(v)).collect::<Option<_>>()?;
        Some(Fixed { column, values })
    }
    /// The name of a column, maybe after that of its table.
    fn column(&self, toks: &[Tok]) -> Option<String> {
        for (i, t) in toks.iter().enumerate() {
            let good = if i % 2 == 0 { matches!(t.t, T::Word | T::Ident) } else { t.t == T::P(b'.') };
            if !good {
                return None;
            }
        }
        let last = toks.last().filter(|_| toks.len() % 2 == 1)?;
        let mut name = String::from_utf8(last.text(self.sql).to_vec()).ok()?;
        if last.t == T::Ident {
            name = name.get(1..name.len() - 1)?.to_string();
            if self.mysql {
                name = name.to_lowercase();
            }
        } else {
            name = name.to_lowercase();
        }
        Some(name)
    }
    fn param(&self, t: &Tok) -> Option<usize> {
        if t.t != T::Param {
            return None;
        }
        if self.mysql {
            return Some(self.all.iter().take_while(|x| x.s < t.s).filter(|x| x.t == T::Param).count());
        }
        std::str::from_utf8(&t.text(self.sql)[1..]).ok()?.parse::<usize>().ok()?.checked_sub(1)
    }
    /// PostgreSQL: a cast that does not change the value. Returns what is before it.
    fn cast<'a>(&self, toks: &'a [Tok], array: bool) -> Option<&'a [Tok]> {
        let Some(i) = toks.iter().position(|t| t.t == T::P(b':')) else { return Some(toks) };
        let mut rest = &toks[i..];
        if array {
            let brackets = |r: &[Tok]| r.len() > 2 && r[r.len() - 2].t == T::P(b'[') && r[r.len() - 1].t == T::P(b']');
            rest = brackets(rest).then(|| &rest[..rest.len() - 2])?;
        }
        let types = ["int", "int2", "int4", "int8", "integer", "smallint", "bigint", "uuid", "text", "varchar"];
        let good = !self.mysql
            && matches!(rest, [_, b, t] if b.t == T::P(b':') && types.iter().any(|w| word_eq(self.sql, t, w)));
        good.then(|| &toks[..i])
    }
    fn text(&self, t: &Tok) -> Option<Vec<u8>> {
        let s = t.text(self.sql);
        // Backslashes mean something or not, depending on the session.
        if t.t != T::Str || s.len() < 2 || s[0] != b'\'' || s.contains(&b'\\') {
            return None;
        }
        let s = &s[1..s.len() - 1];
        let mut out = Vec::with_capacity(s.len());
        let mut i = 0;
        while i < s.len() {
            out.push(s[i]);
            i += if s[i] == b'\'' { 2 } else { 1 };
        }
        Some(out)
    }
    fn value(&self, toks: &[Tok]) -> Option<Source> {
        let toks = self.cast(toks, false)?;
        let int = |t: &Tok| std::str::from_utf8(t.text(self.sql)).ok()?.parse::<i128>().ok();
        Some(match toks {
            [t] if t.t == T::Param => Source::Param(self.param(t)?),
            [t] if t.t == T::Str => Source::Value(Value::Text(self.text(t)?)),
            [t] if t.t == T::Num => match t.text(self.sql) {
                [b'0', b'x', hex @ ..] if self.mysql => Source::Value(Value::Bytes(unhex(hex)?)),
                _ => Source::Value(Value::Int(int(t)?)),
            },
            [m, t] if m.t == T::P(b'-') && t.t == T::Num => Source::Value(Value::Int(-int(t)?)),
            // x'00ff'
            [x, t] if self.mysql && word_eq(self.sql, x, "x") && x.e == t.s => {
                Source::Value(Value::Bytes(unhex(&self.text(t)?)?))
            }
            _ => return None,
        })
    }
    /// PostgreSQL: `any ($1)`, `any ('{1,2}')`, `any (array[1, 2])`.
    fn any(&self, toks: &[Tok]) -> Option<Vec<Source>> {
        if self.mysql || !word_eq(self.sql, toks.first()?, "any") {
            return None;
        }
        match self.cast(self.inside(&toks[1..])?, true)? {
            [t] if t.t == T::Param => Some(vec![Source::Each(self.param(t)?)]),
            [t] if t.t == T::Str => Some(elements(&self.text(t)?)?.into_iter().map(Source::Value).collect()),
            [a, open, list @ .., close]
                if word_eq(self.sql, a, "array") && open.t == T::P(b'[') && close.t == T::P(b']') =>
            {
                list.split(|t| t.t == T::P(b',')).map(|v| self.value(v)).collect()
            }
            _ => None,
        }
    }
}

/// `{1,2,"x"}`
fn elements(t: &[u8]) -> Option<Vec<Value>> {
    let t = t.strip_prefix(b"{")?.strip_suffix(b"}")?;
    if t.is_empty() {
        return Some(vec![]);
    }
    t.split(|c| *c == b',')
        .map(|e| {
            let quoted = e.len() >= 2 && e[0] == b'"' && e[e.len() - 1] == b'"';
            let e = if quoted { &e[1..e.len() - 1] } else { e };
            // Anything that needs more than splitting.
            let plain = !e.iter().any(|c| matches!(c, b'"' | b'\\' | b'{' | b'}'));
            let other = !quoted && (e.is_empty() || e.eq_ignore_ascii_case(b"null") || e.trim_ascii() != e);
            (plain && !other).then(|| Value::Text(e.to_vec()))
        })
        .collect()
}

/// The hashes of the rows that a query reads, for a table whose key is described like this. None = could be any.
pub fn asked(pin: &Pin, desc: &str) -> Option<Vec<u64>> {
    let mysql = desc.starts_with('m');
    let (sql, key) = (pin.sql, columns(desc)?);
    // What is in comments for certain versions may not count.
    if mysql && (crate::sql::find(sql, b"/*!").is_some() || crate::sql::find(sql, b"/*M!").is_some()) {
        return None;
    }
    let sc = if mysql { crate::sql::scan(sql, false) } else { crate::pgsql::sql::scan(sql, false) };
    if sc.broken || sql.contains(&b'\\') {
        return None;
    }
    let fixed = fixed(sql, &sc.toks, mysql);
    let params = match pin.exec {
        None => None,
        Some(x) if mysql => Some(mysql_params(x, sc.toks.iter().filter(|t| t.t == T::Param).count())?),
        Some(x) => Some(pg_params(x)?),
    };
    let param = |n: usize, c: Class, each: bool| -> Option<Vec<Value>> {
        let p = params.as_ref()?.get(n)?.as_ref()?;
        if mysql {
            return Some(vec![match mysql_value(p)? {
                Value::Text(v) if c == Class::Bytes && (v.is_ascii() || pin.as_sent()) => Value::Bytes(v),
                v => v,
            }]);
        }
        // Without a type, the server finds one where the parameter is used first.
        let uses = |t: &&Tok| t.t == T::Param && t.text(sql)[1..] == *(n + 1).to_string().as_bytes();
        pg_values(p, c, each, sc.toks.iter().filter(uses).count() == 1)
    };
    let mut hashes = vec![Xxh3::new()];
    let mut known = 0;
    'key: for (class, name) in key {
        for f in fixed.iter().filter(|f| f.column == name) {
            let mut all: Vec<Vec<u8>> = vec![];
            let clear = f.values.iter().all(|s| {
                let v = match s {
                    Source::Value(v) => Some(vec![v.clone()]),
                    Source::Param(n) => param(*n, class, false),
                    Source::Each(n) => param(*n, class, true),
                };
                let v: Option<Vec<_>> = v.and_then(|v| v.iter().map(|v| v.canon(class)).collect());
                v.map(|v| all.extend(v)).is_some() && all.len() <= MAX_ASKED
            });
            if !clear || all.len() * hashes.len() > MAX_ASKED {
                continue;
            }
            let with = |h: &Xxh3| {
                let one = |v: &Vec<u8>| {
                    let mut h = h.clone();
                    add(&mut h, v);
                    h
                };
                all.iter().map(one).collect::<Vec<_>>()
            };
            hashes = hashes.iter().flat_map(with).collect();
            known += 1;
            continue 'key;
        }
        break;
    }
    (known > 0).then(|| hashes.iter().map(|h| h.digest()).collect())
}

/// Type, a flag and the content. See the two functions that make them.
type Param<'a> = (u32, bool, &'a [u8]);

/// Parameters of MySQL's binary protocol: type, unsigned, content. See `Session::execute`.
fn mysql_params(x: &[u8], n: usize) -> Option<Vec<Option<Param<'_>>>> {
    if n == 0 {
        return Some(vec![]);
    }
    let nulls = x.get(5..5 + n.div_ceil(8))?;
    let at = 5 + nulls.len();
    (*x.get(at)? == 1).then_some(())?;
    let types = x.get(at + 1..at + 1 + 2 * n)?;
    let mut rest = &x[at + 1 + 2 * n..];
    let mut out = vec![];
    for i in 0..n {
        let (t, unsigned) = (types[2 * i], types[2 * i + 1] & 0x80 != 0);
        if nulls[i / 8] >> (i % 8) & 1 == 1 || t == 6 {
            out.push(None);
            continue;
        }
        let len = match t {
            1 => 1,
            2 | 13 => 2,
            3 | 4 | 9 => 4,
            5 | 8 => 8,
            7 | 10 | 11 | 12 => {
                let n = *rest.first()? as usize;
                rest = &rest[1..];
                n
            }
            _ => crate::mysql::wire::get_lenenc(&mut rest)? as usize,
        };
        out.push(Some((t as u32, unsigned, rest.get(..len)?)));
        rest = &rest[len..];
    }
    Some(out)
}
fn mysql_value(p: &Param) -> Option<Value> {
    Some(match *p {
        (1 | 2 | 3 | 8 | 9, unsigned, v) => Value::Int(int_le(v, unsigned)),
        (249..=252, _, v) => Value::Bytes(v.into()),
        (15 | 253 | 254, _, v) => Value::Text(v.into()),
        _ => return None,
    })
}
pub fn int_le(v: &[u8], unsigned: bool) -> i128 {
    let n = v.iter().rev().fold(0i128, |n, b| n << 8 | *b as i128);
    let bits = 8 * v.len();
    if !unsigned && bits > 0 && n >> (bits - 1) & 1 == 1 { n - (1 << bits) } else { n }
}
fn int_be(v: &[u8]) -> i128 {
    let v: Vec<u8> = v.iter().rev().copied().collect();
    int_le(&v, false)
}

/// Parameters of PostgreSQL: type (0 = not given), binary, content. See `pgsql::exchange::Run`.
fn pg_params(x: &[u8]) -> Option<Vec<Option<Param<'_>>>> {
    fn num(b: &mut &[u8], n: usize) -> Option<usize> {
        let (v, rest) = (b.get(..n)?, b.get(n..)?);
        *b = rest;
        Some(v.iter().fold(0, |a, c| a << 8 | *c as usize))
    }
    fn part<'a>(b: &mut &'a [u8]) -> Option<&'a [u8]> {
        let n = num(b, 4)?;
        let (v, rest) = (b.get(..n)?, b.get(n..)?);
        *b = rest;
        Some(v)
    }
    let mut x = x;
    let (mut types, _, _, mut bind) = (part(&mut x)?, part(&mut x)?, part(&mut x)?, part(&mut x)?);
    let given = num(&mut types, 2).unwrap_or(0);
    let types: Vec<u32> = (0..given).map(|_| num(&mut types, 4).map(|t| t as u32)).collect::<Option<_>>()?;
    let n = num(&mut bind, 2)?;
    let formats: Vec<usize> = (0..n).map(|_| num(&mut bind, 2)).collect::<Option<_>>()?;
    let n = num(&mut bind, 2)?;
    let mut out = vec![];
    for i in 0..n {
        let format = match formats.len() {
            0 => 0,
            1 => formats[0],
            _ => *formats.get(i)?,
        };
        let len = num(&mut bind, 4)?;
        if len as u32 == u32::MAX {
            out.push(None);
            continue;
        }
        let v = bind.get(..len)?;
        bind = &bind[len..];
        out.push(Some((types.get(i).copied().unwrap_or(0), format == 1, v)));
    }
    Some(out)
}
/// `once`: the parameter is used in one place only.
fn pg_values(p: &Param, c: Class, each: bool, once: bool) -> Option<Vec<Value>> {
    let (kind, binary, v) = *p;
    let good: &[u32] = match (c, each) {
        (Class::Int, false) => &[20, 21, 23],
        (Class::Int, true) => &[1005, 1007, 1016],
        (Class::Uuid, false) => &[2950],
        (Class::Uuid, true) => &[2951],
        (_, false) => &[25, 1042, 1043],
        (_, true) => &[1009, 1014, 1015],
    };
    if !good.contains(&kind) && (kind != 0 || !once) {
        return None;
    }
    let one = |v: &[u8]| match c {
        Class::Int => matches!(v.len(), 2 | 4 | 8).then(|| Value::Int(int_be(v))),
        Class::Uuid => Some(Value::Bytes(v.into())),
        _ => Some(Value::Text(v.into())),
    };
    if !binary {
        return if each { elements(v) } else { Some(vec![Value::Text(v.into())]) };
    }
    if !each {
        return Some(vec![one(v)?]);
    }
    // Dimensions, whether there are NULLs, type; then length and start of each dimension.
    let int = |at: usize| v.get(at..at + 4).map(|b| u32::from_be_bytes(b.try_into().unwrap()) as usize);
    if int(0)? == 0 {
        return Some(vec![]);
    }
    if int(0)? != 1 || int(4)? != 0 {
        return None;
    }
    let (n, mut at, mut out) = (int(12)?, 20, vec![]);
    for _ in 0..n {
        let len = int(at)?;
        out.push(one(v.get(at + 4..at + 4 + len)?)?);
        at += 4 + len;
    }
    (at == v.len()).then_some(out)
}

#[cfg(test)]
mod tests {
    use super::*;

    const M: &str = "m;i.id";
    const P: &str = "p;i.id";
    fn row(v: &[(Class, Value)]) -> Vec<u64> {
        let mut out = vec![];
        of_row(v, &mut out).unwrap();
        out
    }
    fn int(n: i128) -> u64 {
        row(&[(Class::Int, Value::Int(n))])[0]
    }
    fn text(t: &str) -> Value {
        Value::Text(t.into())
    }
    fn ask(desc: &str, sql: &str) -> Option<Vec<u64>> {
        asked(&Pin { sql: sql.as_bytes(), exec: None, set: &[] }, desc)
    }

    #[test]
    fn rows_by_key() {
        for d in [M, P] {
            for (q, ids) in [
                ("select * from t where id = 5", &[5][..]),
                ("SELECT a, count(*) FROM s.t AS x WHERE (x.ID = 5) AND b > 7 GROUP BY a ORDER BY a LIMIT 3", &[5]),
                ("select * from t where 5 = id and (a = 1 or b = 2)", &[5]),
                ("select * from t where b between 1 and 7 and ((id = '-5'))", &[-5]),
                ("select * from t where id in (1, 2,'3') and a in (7)", &[1, 2, 3]),
                ("select * from t where id = -7 limit 1", &[-7]),
            ] {
                assert_eq!(ask(d, q), Some(ids.iter().map(|i| int(*i)).collect()), "{d} {q}");
            }
            for q in [
                "select * from t",
                "select * from t where a = 5",
                "select * from t where id = 5 or a = 1",
                "select * from t where id > 5",
                "select * from t where id = 5.0",
                "select * from t where id = ' 5'",
                "select * from t where id = '5' collate x",
                "select * from t where not id = 5",
                "select * from t where not (id = 5 and a = 1)",
                "select * from t where a between 1 and id = 5",
                "select * from t where case when a and id = 5 and b then 1 end",
                "select * from t where id = 5 and a in (select b from u)",
                "select (select max(x) from u), a from t where id = 5",
                "select * from t, u where t.id = 5",
                "select * from t a, t b where a.id = 5",
                "select * from t a join t b using (x) where a.id = 5",
                "select * from t where id = 5 union select * from t",
                "with x as (select 1) select * from t where id = 5",
                "select * from t where id = a",
                "select * from t where id in (5, a)",
                "select * from t where id = 5 and a = 'x\\' or 1 = 1 or a = ''",
                "select * from t where a = 1 and lock or id = 5",
                "select * from t where a = 1 || id = 5",
            ] {
                assert_eq!(ask(d, q), None, "{d} {q}");
            }
        }
        assert!(ask(M, "select f(a) from t where id = 5").is_none());
        assert!(ask(M, "select * from t where /*!99999 id = 5 and */ a = 1").is_none());
        assert!(ask(M, "select `a` from `t` where `t`.`Id` = 5").is_some());
        assert!(ask(M, "select * from t where id = \"5\"").is_none());
        let some = |v: &[i128]| Some(v.iter().map(|i| int(*i)).collect::<Vec<_>>());
        assert_eq!(ask(P, "select * from t where \"id\" = '5'::bigint"), some(&[5]));
        assert_eq!(ask(P, "select * from t where id = any('{5,6}'::int[])"), some(&[5, 6]));
        assert_eq!(ask(P, "select * from t where id = any(array[5, 6]) order by 1 offset 1"), some(&[5, 6]));
        assert!(ask(P, "select * from t where id = '5'::float8").is_none());
        assert!(ask(P, "select * from t where \"ID\" = 5").is_none());
        assert!(ask(P, "select * from t where id = E'5'").is_none());
    }

    #[test]
    fn several_columns_and_types() {
        let d = describe(true, &[(Class::Int, "Tenant"), (Class::Text, "code")]).unwrap();
        assert_eq!(d, "m;i.tenant;s.code");
        let r = row(&[(Class::Int, Value::Int(3)), (Class::Text, text("Ab "))]);
        assert_eq!(ask(&d, "select * from t where tenant = 3"), Some(vec![r[0]]));
        assert_eq!(ask(&d, "select * from t where code = 'aB' and tenant = 3"), Some(vec![r[1]]));
        assert_eq!(ask(&d, "select * from t where tenant in (3, 4) and code in ('ab','c')").unwrap().len(), 4);
        assert_eq!(ask(&d, "select * from t where tenant = 3 and code = 'é'"), Some(vec![r[0]]));
        assert_eq!(ask(&d, "select * from t where code = 'ab'"), None);
        assert!(of_row(&[(Class::Text, text("é"))], &mut vec![]).is_none());
        let b = row(&[(Class::Bytes, Value::Bytes(vec![1, 0xff, 0, 0]))]);
        assert_eq!(ask("m;b.id", "select * from t where id = 0x01FF"), Some(b.clone()));
        assert_eq!(ask("m;b.id", "select * from t where id = X'01ff00'"), Some(b));
        let u = "0AB11a22-0000-4000-8000-0000000000ff";
        let r = row(&[(Class::Uuid, text(&u.to_lowercase()))]);
        assert_eq!(ask("p;u.id", &format!("select * from t where id = '{u}'::uuid")), Some(r));
        assert_eq!(describe(false, &[(Class::Int, "a;b"), (Class::Int, "c")]), None);
    }

    #[test]
    fn parameters_of_mysql() {
        // x'..' as VAR_STRING, -2 as LONG, NULL, 200 as unsigned TINY.
        let mut x = vec![0, 1, 0, 0, 0, 0b100, 1, 253, 0, 3, 0, 3, 0, 1, 0x80, 2, b'a', b'b'];
        x.extend_from_slice(&(-2i32).to_le_bytes());
        x.push(200);
        let go = |sql: &str, d: &str| asked(&Pin { sql: sql.as_bytes(), exec: Some(&x), set: &[] }, d);
        let q = "select ? from t where a = ? and b = ? and c = ?";
        assert_eq!(go(q, "m;i.a"), Some(vec![int(-2)]));
        assert_eq!(go(q, "m;i.c"), Some(vec![int(200)]));
        assert_eq!(go(q, "m;i.b"), None);
        let q = "select * from t where a = ? and b in (?, ?, ?)";
        assert_eq!(go(q, "m;s.a;i.b"), Some(row(&[(Class::Text, text("AB"))])));
        // Bytes as a string.
        let x = [0, 1, 0, 0, 0, 0, 1, 253, 0, 2, 0xff, 1];
        let go = |set: &[String]| asked(&Pin { sql: b"select * from t where a = ?", exec: Some(&x), set }, "m;b.a");
        let want = Some(row(&[(Class::Bytes, Value::Bytes(vec![0xff, 1]))]));
        assert_eq!((go(&[]), go(&["SET NAMES latin1".into()])), (want.clone(), want));
        assert_eq!(go(&["SET character_set_client = latin1".into()]), None);
    }

    #[test]
    fn parameters_of_postgresql() {
        let exec = |types: &[u32], formats: &[u16], vals: &[&[u8]]| {
            let p = |b: Vec<u8>| [&(b.len() as u32).to_be_bytes()[..], &b].concat();
            let n = |n: usize| (n as u16).to_be_bytes().to_vec();
            let t = [n(types.len()), types.iter().flat_map(|t| t.to_be_bytes()).collect()].concat();
            let mut b = [n(formats.len()), formats.iter().flat_map(|t| t.to_be_bytes()).collect()].concat();
            b.extend(n(vals.len()));
            vals.iter().for_each(|v| b.extend(p(v.to_vec())));
            b.extend([0, 0]);
            [p(t), p(b"BDE".to_vec()), p(vec![0; 4]), p(b)].concat()
        };
        let go = |sql: &str, d: &str, x: Vec<u8>| asked(&Pin { sql: sql.as_bytes(), exec: Some(&x), set: &[] }, d);
        let q = "select * from t where id = $1";
        assert_eq!(go(q, P, exec(&[], &[], &[b"5"])), Some(vec![int(5)]));
        assert_eq!(go(q, P, exec(&[23], &[1], &[&[0, 0, 0, 5]])), Some(vec![int(5)]));
        assert_eq!(go(q, P, exec(&[], &[1], &[&[0, 0, 0, 0, 0, 0, 0, 5]])), Some(vec![int(5)]));
        // float8
        assert_eq!(go(q, P, exec(&[701], &[1], &[&[0, 0, 0, 0, 0, 0, 0, 5]])), None);
        let twice = "select $1::float8 from t where id = $1";
        assert_eq!(go(twice, P, exec(&[], &[1], &[&[0, 0, 0, 0, 0, 0, 0, 5]])), None);
        let q = "select * from t where a = $2 and id = any($1)";
        assert_eq!(go(q, P, exec(&[], &[], &[b"{5,7}", b"x"])), Some(vec![int(5), int(7)]));
        let many = [
            0, 0, 0, 1, 0, 0, 0, 0, 0, 0, 0, 23, 0, 0, 0, 2, 0, 0, 0, 1, 0, 0, 0, 4, 0, 0, 0, 5, 0, 0, 0, 4, 255, 255,
            255, 255,
        ];
        assert_eq!(go(q, P, exec(&[1007, 25], &[1, 0], &[&many, b"x"])), Some(vec![int(5), int(-1)]));
        assert_eq!(go(q, P, exec(&[], &[], &[b"{5,NULL}", b"x"])), None);
    }
}
