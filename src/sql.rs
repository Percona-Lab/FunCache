//! A small, allocation-light SQL scanner.
//!
//! The proxy does not need a full parse tree. It needs to know, for every statement: may the result be
//! cached at all, which tables are involved, what is the statement's pattern (digest), and does it change
//! the session in a way that changes later results. When the scanner is unsure it says so, and callers
//! treat "unsure" as "do not cache".

use std::hash::Hasher;
use xxhash_rust::xxh3::Xxh3;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum T {
    Word,
    /// `quoted`
    Ident,
    Str,
    /// "double quoted": a string, or an identifier under ANSI_QUOTES.
    DStr,
    Num,
    Param,
    /// @x
    UserVar,
    /// @@x
    SysVar,
    P(u8),
}

#[derive(Clone, Copy, Debug)]
pub struct Tok {
    pub t: T,
    pub s: u32,
    pub e: u32,
}

impl Tok {
    pub fn text<'a>(&self, sql: &'a [u8]) -> &'a [u8] {
        &sql[self.s as usize..self.e as usize]
    }
}

/// Instruction given in a `/* sqlcache: ... */` or `/*+ sqlcache: ... */` comment.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash)]
pub struct Directive {
    /// 0 means "do not cache".
    pub ttl_ms: Option<u64>,
    /// Up to this age, changes of the data do not matter.
    pub min_ttl_ms: Option<u64>,
    pub prefetch: Option<bool>,
    /// Ignore the stored result, run the query and store the new result.
    pub refresh: bool,
}

pub struct Scan {
    pub toks: Vec<Tok>,
    pub directive: Option<Directive>,
    /// Byte ranges of the statement without ordinary comments. Hints and `/*! */` stay in.
    pub canon: Vec<(u32, u32)>,
    /// Byte ranges of cache hints written as `/*+ */`. The server would warn about them.
    pub cut: Vec<(u32, u32)>,
    /// Unterminated string or comment.
    pub broken: bool,
}

fn is_word_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c == b'$' || c >= 0x80
}
fn is_word(c: u8) -> bool {
    is_word_start(c) || c.is_ascii_digit()
}

pub fn parse_duration_ms(s: &str) -> Option<u64> {
    let s = s.trim();
    let n = s.find(|c: char| !(c.is_ascii_digit() || c == '.')).unwrap_or(s.len());
    let v: f64 = s[..n].parse().ok()?;
    let mult = match s[n..].trim() {
        "ms" => 1.0,
        "" | "s" | "sec" => 1000.0,
        "m" | "min" => 60_000.0,
        "h" => 3_600_000.0,
        "d" => 86_400_000.0,
        _ => return None,
    };
    Some((v * mult) as u64)
}

pub fn parse_directive(body: &str) -> Option<Directive> {
    let body = body.trim();
    if let Some(rest) = body.strip_prefix('+').unwrap_or(body).trim_start().strip_prefix("sqlcache:") {
        return Some(directives(rest));
    }
    // ProxySQL annotation: /*+ ;cache_ttl=5000 */ in milliseconds.
    let rest = body.strip_prefix('+')?;
    if !rest.trim_start().starts_with(';') {
        return None;
    }
    rest.split(';')
        .find_map(|p| p.trim().strip_prefix("cache_ttl="))
        .and_then(|v| v.trim().parse().ok())
        .map(|v| Directive { ttl_ms: Some(v), ..Default::default() })
}

fn directives(s: &str) -> Directive {
    let mut d = Directive::default();
    for part in s.split([',', ' ']).map(str::trim).filter(|p| !p.is_empty()) {
        match part.split_once('=').unwrap_or((part, "")) {
            ("off", _) => d.ttl_ms = Some(0),
            ("refresh", _) => d.refresh = true,
            ("ttl", v) => d.ttl_ms = parse_duration_ms(v),
            ("min_ttl", v) => d.min_ttl_ms = parse_duration_ms(v),
            ("prefetch", v) => d.prefetch = Some(matches!(v, "" | "on" | "1" | "true")),
            _ => tracing::debug!("unknown sqlcache directive: {part}"),
        }
    }
    d
}

/// What a session has set for all its queries: the same words as in a comment.
pub fn session_directive(s: &str) -> Option<Directive> {
    let d = Directive { refresh: false, ..directives(s) };
    (d != Directive::default()).then_some(d)
}
/// The same, from the value in a SET statement. None also for anything that is not a plain string.
pub fn session_value(sql: &[u8], val: &[Tok]) -> Option<Directive> {
    let [t] = val else { return None };
    let s = std::str::from_utf8(t.text(sql)).ok()?;
    match t.t {
        T::Str | T::DStr => session_directive(s.get(1..s.len().max(2) - 1)?),
        T::Word => session_directive(s),
        _ => None,
    }
}

/// The hints for a query: those in its comment, and those that the session has set.
#[derive(Clone, Copy, Debug, Default, PartialEq, Hash)]
pub struct Hints {
    pub comment: Option<Directive>,
    pub session: Option<Directive>,
}

impl Scan {
    /// The command to send to the server when it differs from `cmd`, which is a command byte
    /// followed by the scanned statement: the same without cache hints in `/*+ */`.
    pub fn without_hints(&self, cmd: &[u8]) -> Option<Vec<u8>> {
        if self.cut.is_empty() || self.broken {
            return None;
        }
        let mut out = Vec::with_capacity(cmd.len());
        let mut at = 0;
        for &(a, b) in &self.cut {
            out.extend_from_slice(&cmd[at..a as usize + 1]);
            out.push(b' ');
            at = b as usize + 1;
        }
        out.extend_from_slice(&cmd[at..]);
        Some(out)
    }
}

/// Split a statement into tokens. `nobs` is the NO_BACKSLASH_ESCAPES state of the session.
pub fn scan(sql: &[u8], nobs: bool) -> Scan {
    let mut out = Scan {
        toks: Vec::with_capacity(32),
        directive: None,
        canon: Vec::with_capacity(2),
        cut: vec![],
        broken: false,
    };
    let n = sql.len();
    let mut i = 0;
    let mut keep = 0; // start of the current comment-free range
    let mut versioned = false;
    macro_rules! drop_comment {
        ($from:expr, $to:expr) => {{
            if $from > keep {
                out.canon.push((keep as u32, $from as u32));
            }
            keep = $to;
        }};
    }
    while i < n {
        let c = sql[i];
        let s = i;
        let t = match c {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => {
                i += 1;
                continue;
            }
            b'#' => {
                while i < n && sql[i] != b'\n' {
                    i += 1;
                }
                drop_comment!(s, i);
                continue;
            }
            b'-' if sql.get(i + 1) == Some(&b'-') && sql.get(i + 2).is_none_or(|c| c.is_ascii_whitespace()) => {
                while i < n && sql[i] != b'\n' {
                    i += 1;
                }
                // Entity Framework writes its tags like this.
                let dir = std::str::from_utf8(&sql[s + 2..i]).ok().and_then(parse_directive);
                out.directive = dir.or(out.directive);
                drop_comment!(s, i);
                continue;
            }
            b'*' if versioned && sql.get(i + 1) == Some(&b'/') => {
                versioned = false;
                i += 2;
                continue;
            }
            b'/' if sql.get(i + 1) == Some(&b'*') => {
                let after = sql.get(i + 2).copied().unwrap_or(0);
                if after == b'!' || (after == b'M' && sql.get(i + 3) == Some(&b'!')) {
                    // Executable comment: its content is part of the statement.
                    i += if after == b'!' { 3 } else { 4 };
                    while i < n && sql[i].is_ascii_digit() {
                        i += 1;
                    }
                    versioned = true;
                    continue;
                }
                match find(&sql[i + 2..], b"*/") {
                    Some(p) => {
                        let body = &sql[i + 2..i + 2 + p];
                        i += p + 4;
                        let dir = std::str::from_utf8(body).ok().and_then(parse_directive);
                        if dir.is_some() {
                            out.directive = dir;
                            if after == b'+' {
                                out.cut.push((s as u32, i as u32));
                            }
                        }
                        // Optimizer hints influence the statement, so they stay in the key.
                        if dir.is_some() || after != b'+' {
                            drop_comment!(s, i);
                        }
                    }
                    None => {
                        out.broken = true;
                        break;
                    }
                }
                continue;
            }
            b'\'' | b'"' | b'`' => {
                i += 1;
                loop {
                    if i >= n {
                        out.broken = true;
                        break;
                    }
                    if sql[i] == b'\\' && c != b'`' && !nobs {
                        i += 2;
                    } else if sql[i] == c {
                        if sql.get(i + 1) == Some(&c) {
                            i += 2;
                        } else {
                            i += 1;
                            break;
                        }
                    } else {
                        i += 1;
                    }
                }
                i = i.min(n);
                match c {
                    b'\'' => T::Str,
                    b'"' => T::DStr,
                    _ => T::Ident,
                }
            }
            b'0'..=b'9' => {
                num(sql, &mut i);
                T::Num
            }
            b'.' if sql.get(i + 1).is_some_and(u8::is_ascii_digit)
                && !matches!(out.toks.last(), Some(t) if t.e as usize == i && matches!(t.t, T::Word | T::Ident)) =>
            {
                num(sql, &mut i);
                T::Num
            }
            b'?' => {
                i += 1;
                T::Param
            }
            b'@' => {
                i += 1;
                let sys = sql.get(i) == Some(&b'@');
                if sys {
                    i += 1;
                }
                while i < n && (is_word(sql[i]) || sql[i] == b'.') {
                    i += 1;
                }
                if sys { T::SysVar } else { T::UserVar }
            }
            c if is_word_start(c) => {
                while i < n && is_word(sql[i]) {
                    i += 1;
                }
                T::Word
            }
            _ => {
                i += 1;
                T::P(c)
            }
        };
        out.toks.push(Tok { t, s: s as u32, e: i as u32 });
    }
    if keep < n {
        out.canon.push((keep as u32, n as u32));
    }
    while matches!(out.toks.last(), Some(Tok { t: T::P(b';'), .. })) {
        out.toks.pop();
    }
    out
}

pub fn num(sql: &[u8], i: &mut usize) {
    while *i < sql.len()
        && (is_word(sql[*i])
            || sql[*i] == b'.'
            || (matches!(sql[*i], b'+' | b'-')
                && matches!(sql[*i - 1], b'e' | b'E')
                && !sql[..*i].ends_with(b"0xe")
                && sql.get(*i + 1).is_some_and(u8::is_ascii_digit)))
    {
        *i += 1;
    }
}

pub fn find(h: &[u8], needle: &[u8]) -> Option<usize> {
    h.windows(needle.len()).position(|w| w == needle)
}

impl Scan {
    /// Hash the statement text without comments and outer white space.
    pub fn canon(&self, h: &mut blake3::Hasher, q: &[u8]) {
        let last = self.canon.len().wrapping_sub(1);
        for (i, &(a, b)) in self.canon.iter().enumerate() {
            let mut s = &q[a as usize..b as usize];
            if i == 0 {
                s = s.trim_ascii_start();
            }
            if i == last {
                s = s.trim_ascii_end();
            }
            // A comment separates what is around it: a/**/b is not ab.
            if i > 0 {
                h.update(b" ");
            }
            h.update(s);
        }
    }

    /// Hash of the statement pattern: literals become `?`, lists collapse, unquoted words ignore case.
    pub fn digest(&self, sql: &[u8]) -> u64 {
        struct H(Xxh3);
        impl Sink for H {
            fn put(&mut self, b: &[u8], _: bool) {
                self.0.write(b);
                self.0.write(b" ");
            }
        }
        let mut h = H(Xxh3::new());
        self.normalize(sql, &mut h);
        h.0.digest()
    }

    pub fn digest_text(&self, sql: &[u8]) -> String {
        struct S(Vec<u8>);
        impl Sink for S {
            fn put(&mut self, b: &[u8], glued: bool) {
                let tight = (glued && b == b"(")
                    || matches!(b, b"," | b")" | b"." | b";")
                    || (glued && b == b":")
                    || matches!(self.0.last(), Some(b'(' | b'.') | None)
                    || self.0.ends_with(b"::");
                if !tight {
                    self.0.push(b' ');
                }
                self.0.extend_from_slice(b);
            }
        }
        let mut s = S(Vec::with_capacity(sql.len()));
        self.normalize(sql, &mut s);
        s.0.truncate(4096);
        String::from_utf8_lossy(&s.0).into_owned()
    }

    fn normalize(&self, sql: &[u8], out: &mut impl Sink) {
        let mut buf = [0u8; 64];
        let mut lit = false; // the last thing written was a literal
        let mut comma = false; // a comma after a literal is pending
        let mut end = 0;
        for t in &self.toks {
            let glued = std::mem::replace(&mut end, t.e) == t.s;
            let is_lit = matches!(t.t, T::Str | T::DStr | T::Num | T::Param);
            if is_lit {
                if !lit {
                    out.put(b"?", false);
                }
                comma = false;
                lit = true;
                continue;
            }
            if comma {
                out.put(b",", false);
                comma = false;
            }
            if lit && t.t == T::P(b',') {
                comma = true;
                continue;
            }
            lit = false;
            let x = t.text(sql);
            if t.t == T::Word && x.len() <= buf.len() {
                let b = &mut buf[..x.len()];
                b.copy_from_slice(x);
                b.make_ascii_lowercase();
                out.put(b, false);
            } else {
                out.put(x, glued);
            }
        }
    }
}

trait Sink {
    /// `glued`: directly follows the token before it.
    fn put(&mut self, b: &[u8], glued: bool);
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Kind {
    Select,
    Write,
    Set,
    Use,
    Other,
}

/// Why a statement can never, or only on explicit request, be cached.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, serde::Serialize)]
#[serde(rename_all = "snake_case")]
pub enum Block {
    NotSelect,
    MultiStatement,
    LockingRead,
    SelectInto,
    SessionFunction,
    SessionVariable,
    CalcFoundRows,
    Unparsed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Effect {
    #[default]
    None,
    /// Assignments (variable, statement text to replay). `opaque` = the value cannot be known.
    Set {
        vars: Vec<SetVar>,
        opaque: bool,
        /// Of @sqlcache: hints for all queries of the session; Some(None) = no longer any.
        hint: Option<Option<Directive>>,
    },
    Use(String),
    /// Tables written; None = unknown, treat as all.
    Write(Option<Vec<String>>),
    /// CALL, EXECUTE: may do anything to the session.
    Opaque,
    TempTable(String),
    LockTables,
    UnlockTables,
    Kill(u64),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SetVar {
    pub name: String,
    pub sql: String,
    /// The new value depends on earlier session state.
    pub chained: bool,
}

/// Everything that is the same for all statements of one pattern.
#[derive(Clone, Debug)]
pub struct Shape {
    pub kind: Kind,
    /// Referenced tables in lower case, as written: `t` or `db.t`.
    pub tables: Vec<String>,
    pub tables_unknown: bool,
    pub block: Option<Block>,
    /// Names of called functions, if the server has to be asked about them.
    pub functions: Vec<String>,
    /// Uses NOW(), RAND() and the like: only cached when asked for explicitly.
    pub nondeterministic: bool,
    /// Reads only rows or documents whose key it names, as far as the text tells: see `crate::keys`.
    pub pinned: bool,
    /// Leaves something in the session that the cache need not know about: a lock with a name, LISTEN, a cursor.
    pub keeps: bool,
}

/// See `Shape::keeps`.
pub fn keeps(sql: &[u8], toks: &[Tok]) -> bool {
    const LOCKS: [&str; 5] = [
        "get_lock",
        "pg_advisory_lock",
        "pg_advisory_lock_shared",
        "pg_try_advisory_lock",
        "pg_try_advisory_lock_shared",
    ];
    let is = |i: usize, w: &str| toks.get(i).is_some_and(|t| word_eq(sql, t, w));
    is(0, "listen")
        || is(0, "handler")
        || is(0, "declare") && toks.iter().any(|t| word_eq(sql, t, "hold"))
        || toks.iter().any(|t| t.t == T::Word && LOCKS.iter().any(|w| word_eq(sql, t, w)))
}

pub fn word_eq(sql: &[u8], t: &Tok, w: &str) -> bool {
    t.t == T::Word && t.text(sql).eq_ignore_ascii_case(w.as_bytes())
}
/// A word or name as it is compared: without quotes, in lower case.
pub fn lower(sql: &[u8], t: &Tok) -> String {
    let x = String::from_utf8_lossy(t.text(sql));
    match t.t {
        T::Ident => x[1..x.len().saturating_sub(1).max(1)].replace("``", "`").replace("\"\"", "\"").to_lowercase(),
        _ => x.to_lowercase(),
    }
}

const NONDET: &[&str] = &[
    "now",
    "sysdate",
    "curdate",
    "curtime",
    "current_timestamp",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "utc_timestamp",
    "utc_date",
    "utc_time",
    "unix_timestamp",
    "rand",
    "uuid",
    "uuid_short",
    "random_bytes",
    "uuid_v4",
    "uuid_v7",
    "sys_guid",
];
/// These work without parentheses.
const NONDET_BARE: &[&str] = &[
    "current_timestamp",
    "current_date",
    "current_time",
    "localtime",
    "localtimestamp",
    "utc_timestamp",
    "utc_date",
    "utc_time",
    "sysdate",
];
const SESSION_FN: &[&str] = &[
    "connection_id",
    "last_insert_id",
    "found_rows",
    "row_count",
    "get_lock",
    "release_lock",
    "release_all_locks",
    "is_free_lock",
    "is_used_lock",
    "sleep",
    "benchmark",
    "user",
    "current_user",
    "session_user",
    "system_user",
    "current_role",
    "load_file",
    "master_pos_wait",
    "source_pos_wait",
    "wait_for_executed_gtid_set",
    "master_gtid_wait",
    "nextval",
    "lastval",
    "setval",
    "ps_current_thread_id",
    "roles_graphml",
    "icu_version",
    // XPath expressions can read variables: '/a[$@i]'. The pattern of a query does not have its strings.
    "extractvalue",
    "updatexml",
];

/// Analyse the statement pattern. Called once per digest.
pub fn shape(sql: &[u8], sc: &Scan) -> Shape {
    let toks = &sc.toks[..];
    let first = toks.iter().find(|t| t.t != T::P(b'(')).map(|t| lower(sql, t)).unwrap_or_default();
    let mut kind = match first.as_str() {
        "select" | "with" | "table" | "values" => Kind::Select,
        "insert" | "update" | "delete" | "replace" | "load" | "truncate" | "alter" | "drop" | "rename" | "create"
        | "import" | "optimize" => Kind::Write,
        "set" => Kind::Set,
        "use" => Kind::Use,
        _ => Kind::Other,
    };
    let mut block = None;
    let mut deny = |b: Block| {
        block.get_or_insert(b);
    };
    if sc.broken {
        deny(Block::Unparsed);
    }
    let mut nondeterministic = false;
    let mut depth = 0i32;
    for (i, t) in toks.iter().enumerate() {
        let next = toks.get(i + 1).map(|t| t.t);
        let after_dot = i > 0 && toks[i - 1].t == T::P(b'.');
        match t.t {
            T::P(b'(') => depth += 1,
            T::P(b')') => depth -= 1,
            T::P(b';') => deny(Block::MultiStatement),
            T::UserVar | T::SysVar => deny(Block::SessionVariable),
            T::Word if !after_dot => {
                let w = lower(sql, t);
                let w = w.as_str();
                let call = next == Some(T::P(b'('));
                if first == "with" && depth == 0 && matches!(w, "update" | "delete" | "insert" | "replace") && !call {
                    kind = Kind::Write;
                }
                if call && SESSION_FN.contains(&w) || w == "current_user" || w == "current_role" {
                    deny(Block::SessionFunction);
                }
                if call && NONDET.contains(&w) || NONDET_BARE.contains(&w) {
                    nondeterministic = true;
                }
                match w {
                    "sql_calc_found_rows" => deny(Block::CalcFoundRows),
                    "into" => deny(Block::SelectInto),
                    "sql_no_cache" => {}
                    "for" if toks.get(i + 1).is_some_and(|n| word_eq(sql, n, "update") || word_eq(sql, n, "share")) => {
                        deny(Block::LockingRead)
                    }
                    "lock" if toks.get(i + 1).is_some_and(|n| word_eq(sql, n, "in")) => deny(Block::LockingRead),
                    // MariaDB: NEXT VALUE FOR seq
                    "next" | "previous" if toks.get(i + 1).is_some_and(|n| word_eq(sql, n, "value")) => {
                        deny(Block::SessionFunction)
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    if kind != Kind::Select {
        block = Some(if block == Some(Block::MultiStatement) { Block::MultiStatement } else { Block::NotSelect });
    }
    let (tables, tables_unknown) = tables(sql, toks);
    Shape {
        kind,
        tables,
        tables_unknown: tables_unknown || sc.broken,
        block,
        functions: vec![],
        nondeterministic,
        pinned: kind == Kind::Select && crate::keys::pinned(sql, sc, true),
        keeps: keeps(sql, toks),
    }
}

/// Collect table names. Returns (names, unsure).
fn tables(sql: &[u8], toks: &[Tok]) -> (Vec<String>, bool) {
    #[derive(Clone, Copy, Default)]
    struct Level {
        in_from: bool,
        expect: bool,
        func_from: bool, // FROM here belongs to EXTRACT(), TRIM(), ...
    }
    let mut st = vec![Level::default()];
    let mut found: Vec<(String, usize)> = vec![];
    let mut unknown = false;
    let deletes = toks.first().is_some_and(|t| word_eq(sql, t, "delete") || word_eq(sql, t, "with"));
    let mut i = 0;
    while i < toks.len() {
        let t = toks[i];
        let top = st.len() == 1;
        let lv = st.last_mut().unwrap();
        match t.t {
            T::P(b'(') => {
                let func_from = i > 0
                    && ["extract", "trim", "substring", "substr", "mid", "overlay"]
                        .iter()
                        .any(|f| word_eq(sql, &toks[i - 1], f));
                let new = Level { in_from: lv.expect, expect: lv.expect, func_from };
                lv.expect = false;
                st.push(new);
            }
            T::P(b')') => {
                if st.len() > 1 {
                    st.pop();
                }
            }
            T::P(b',') if lv.in_from => lv.expect = true,
            T::P(b'{') if lv.expect => unknown = true,
            T::P(b';') => *lv = Level::default(),
            T::DStr | T::Str if lv.expect => {
                unknown = true;
                lv.expect = false;
            }
            T::Word | T::Ident => {
                let kw = if t.t == T::Word { lower(sql, &t) } else { String::new() };
                let after_dot = i > 0 && toks[i - 1].t == T::P(b'.');
                match kw.as_str() {
                    _ if after_dot => {}
                    "from" => {
                        if !lv.func_from {
                            (lv.in_from, lv.expect) = (true, true);
                        }
                    }
                    "join" if in_for_hint(sql, toks, i) => {}
                    "order" | "group" if in_for_hint(sql, toks, i) => {}
                    "join" => (lv.in_from, lv.expect) = (true, true),
                    // DELETE FROM a USING t AS a JOIN ...; not JOIN ... USING (column).
                    "using" if top && deletes && !kw_call(toks, i) => (lv.in_from, lv.expect) = (true, true),
                    "straight_join" if lv.in_from => (lv.in_from, lv.expect) = (true, true),
                    // ON DUPLICATE KEY UPDATE, FOR UPDATE, ON UPDATE are not table positions.
                    "update" if i > 0 && ["key", "for", "on"].iter().any(|w| word_eq(sql, &toks[i - 1], w)) => {
                        *lv = Level::default()
                    }
                    "insert" | "replace" if toks.get(i + 1).is_some_and(|n| n.t == T::P(b'(')) => {}
                    "update" | "insert" | "replace" | "table" | "into" | "truncate" => {
                        (lv.in_from, lv.expect) = (kw == "update", true)
                    }
                    "low_priority" | "delayed" | "high_priority" | "ignore" | "quick" | "lateral" | "only"
                        if lv.expect => {}
                    "dual" if lv.expect => lv.expect = false,
                    "where" | "group" | "order" | "having" | "limit" | "union" | "except" | "intersect" | "window"
                    | "select" | "set" | "values" | "for" | "returning" | "with"
                        if !(kw == "for" && in_index_hint(sql, toks, i)) =>
                    {
                        (lv.in_from, lv.expect) = (false, false)
                    }
                    _ if lv.expect => {
                        lv.expect = false;
                        let mut name = lower(sql, &t);
                        let start = i;
                        while toks.get(i + 1).is_some_and(|d| d.t == T::P(b'.')) {
                            let Some(n) = toks.get(i + 2) else { break };
                            if n.t == T::DStr {
                                unknown = true;
                            }
                            name = format!("{name}.{}", lower(sql, n));
                            i += 2;
                        }
                        // Table functions such as JSON_TABLE( are not tables.
                        let call = kw_call(toks, i)
                            && t.t == T::Word
                            && !matches!(prev_word(sql, toks, start).as_str(), "into" | "insert" | "replace");
                        if !call {
                            found.push((name, start));
                        }
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        i += 1;
    }
    // Remove names defined by WITH, except where the name still means the real table.
    let ctes = ctes(sql, toks, false);
    let mut out: Vec<String> = found
        .into_iter()
        .filter(|(n, pos)| !ctes.iter().any(|(c, valid)| c == n && valid.contains(pos)))
        .map(|(n, _)| n)
        .collect();
    out.sort();
    out.dedup();
    (out, unknown)
}

/// USE INDEX FOR JOIN (...) inside a table reference.
fn in_index_hint(sql: &[u8], toks: &[Tok], i: usize) -> bool {
    i > 0 && (word_eq(sql, &toks[i - 1], "index") || word_eq(sql, &toks[i - 1], "key"))
}
fn in_for_hint(sql: &[u8], toks: &[Tok], i: usize) -> bool {
    i > 1 && word_eq(sql, &toks[i - 1], "for") && in_index_hint(sql, toks, i - 1)
}
pub fn kw_call(toks: &[Tok], i: usize) -> bool {
    toks.get(i + 1).is_some_and(|n| n.t == T::P(b'('))
}
fn prev_word(sql: &[u8], toks: &[Tok], i: usize) -> String {
    if i == 0 { String::new() } else { lower(sql, &toks[i - 1]) }
}

/// Names defined by WITH, and the tokens among which each has this meaning: from its definition to the end of the query
/// that the WITH belongs to. `forward`: with RECURSIVE, also the definitions before it can use it, as in PostgreSQL.
/// MySQL takes such a name for a table. MariaDB does not, but there a table too many does no harm.
pub fn ctes(sql: &[u8], toks: &[Tok], forward: bool) -> Vec<(String, std::ops::Range<usize>)> {
    let mut out = vec![];
    let close = |mut i: usize| {
        let mut d = 0;
        while i < toks.len() {
            match toks[i].t {
                T::P(b'(') => d += 1,
                T::P(b')') => {
                    d -= 1;
                    if d == 0 {
                        return i;
                    }
                }
                _ => {}
            }
            i += 1;
        }
        toks.len()
    };
    // The parenthesis around the query, or the end of the statement.
    let scope = |from: usize| {
        let mut d = 0;
        for (i, t) in toks.iter().enumerate().skip(from) {
            match t.t {
                T::P(b'(') => d += 1,
                T::P(b')') if d == 0 => return i,
                T::P(b')') => d -= 1,
                T::P(b';') if d == 0 => return i,
                _ => {}
            }
        }
        toks.len()
    };
    for w in 0..toks.len() {
        if !word_eq(sql, &toks[w], "with") {
            continue;
        }
        let until = scope(w);
        let mut i = w + 1;
        let recursive = toks.get(i).is_some_and(|t| word_eq(sql, t, "recursive"));
        if recursive {
            i += 1;
        }
        while let Some(t) = toks.get(i).filter(|t| matches!(t.t, T::Word | T::Ident)) {
            let name = lower(sql, t);
            let start = if forward { w } else { i };
            i += 1;
            if toks.get(i).is_some_and(|t| t.t == T::P(b'(')) {
                i = close(i) + 1;
            }
            if !toks.get(i).is_some_and(|t| word_eq(sql, t, "as")) {
                break;
            }
            let end = close(i + 1);
            out.push((name, if recursive { start } else { end + 1 }..until));
            i = end + 1;
            if !toks.get(i).is_some_and(|t| t.t == T::P(b',')) {
                break;
            }
            i += 1;
        }
    }
    out
}

/// What the statement does to the session. A multi-statement string yields one effect per statement.
pub fn effects(sql: &[u8], sc: &Scan) -> Vec<Effect> {
    sc.toks.split(|t| t.t == T::P(b';')).filter(|p| !p.is_empty()).map(|p| effect(sql, p)).collect()
}

fn effect(sql: &[u8], toks: &[Tok]) -> Effect {
    let w = |i: usize| toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    let first = w(0);
    match first.as_str() {
        "set" => set_effect(sql, toks),
        "use" => Effect::Use(toks.get(1).map(|t| original(sql, t)).unwrap_or_default()),
        "call" | "execute" | "prepare" => {
            if first == "prepare" {
                Effect::None
            } else {
                Effect::Opaque
            }
        }
        // MariaDB: compound statements outside of procedures.
        "begin" if !matches!(w(1).as_str(), "" | "work") => Effect::Opaque,
        "if" | "while" | "loop" | "repeat" | "for" | "case" | "declare" => Effect::Opaque,
        // MariaDB: ANALYZE UPDATE ... does it, too.
        "analyze"
            if toks.iter().any(|t| ["insert", "update", "delete", "replace"].iter().any(|k| word_eq(sql, t, k))) =>
        {
            Effect::Write(None)
        }
        "lock" => Effect::LockTables,
        "unlock" => Effect::UnlockTables,
        "kill" => match toks.last().filter(|t| t.t == T::Num) {
            Some(t) => String::from_utf8_lossy(t.text(sql)).parse().map(Effect::Kill).unwrap_or_default(),
            None => Effect::None,
        },
        "create" if toks.iter().take(4).any(|t| word_eq(sql, t, "temporary")) => {
            let p = toks.iter().position(|t| word_eq(sql, t, "table")).unwrap_or(0) + 1;
            let p = if w(p) == "if" { p + 3 } else { p };
            let name = if toks.get(p + 1).is_some_and(|t| t.t == T::P(b'.')) { w(p + 2) } else { w(p) };
            Effect::TempTable(name)
        }
        "insert" | "update" | "delete" | "replace" | "with" => {
            if first == "with" && !toks.iter().any(|t| ["update", "delete"].iter().any(|k| word_eq(sql, t, k))) {
                return Effect::None;
            }
            let (t, unknown) = tables(sql, toks);
            Effect::Write((!unknown && !t.is_empty()).then_some(t))
        }
        "load" | "truncate" | "alter" | "drop" | "rename" | "create" | "import" => Effect::Write(None),
        _ => Effect::None,
    }
}

/// Does this open a transaction? Statements in it do not wait for limits, so this one has to.
pub fn begins(sql: &[u8], sc: &Scan) -> bool {
    let w = |i: usize| sc.toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    match w(0).as_str() {
        "begin" => true,
        "start" => w(1) == "transaction",
        _ => false,
    }
}

/// Statements about transactions.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Boundary {
    Begin {
        snapshot: bool,
    },
    Commit,
    Rollback,
    /// Isolation level, for the next transaction or for the session.
    Level(&'static str, bool),
}

/// Of the text of a pattern.
pub fn boundary(text: &str) -> Option<Boundary> {
    let w: Vec<String> =
        text.split([' ', '\n', '\t', ',', ';']).filter(|w| !w.is_empty()).take(12).map(|w| w.to_lowercase()).collect();
    let has = |x: &str| w.iter().any(|w| w == x);
    let at = |i: usize| w.get(i).map_or("", |w| w.as_str());
    Some(match at(0) {
        "begin" if w.len() == 1 || at(1) == "work" => Boundary::Begin { snapshot: false },
        "start" if at(1) == "transaction" => Boundary::Begin { snapshot: has("snapshot") },
        "commit" => Boundary::Commit,
        "rollback" if !has("to") => Boundary::Rollback,
        "set" if at(1) == "transaction" || at(2) == "transaction" && ["session", "local"].contains(&at(1)) => {
            let l = w.iter().position(|w| w == "level")?;
            let level = match (at(l + 1), at(l + 2)) {
                ("serializable", _) => "SERIALIZABLE",
                ("repeatable", _) => "REPEATABLE READ",
                (_, "committed") => "READ COMMITTED",
                (_, "uncommitted") => "READ UNCOMMITTED",
                _ => return None,
            };
            Boundary::Level(level, at(1) != "transaction")
        }
        _ => return None,
    })
}

/// The tables that a query reads, with their databases. None = unknown.
pub fn tables_of(q: &str, db: &str) -> Option<Vec<String>> {
    let sc = scan(q.as_bytes(), false);
    let (t, unknown) = tables(q.as_bytes(), &sc.toks);
    (!unknown && !sc.broken).then(|| t.iter().map(|t| crate::policy::qualify(t, db)).collect())
}

/// What a statement from the binary log does to privileges.
#[derive(Debug, PartialEq)]
pub enum Access {
    /// Nothing.
    Same,
    /// Nobody can do less than before, but roles may have other members now.
    More,
    /// These accounts, users or roles, may have lost something.
    Less(Vec<String>),
    /// It is not clear who has lost something.
    Unclear,
    /// What was written to the privilege tables directly counts from now on.
    Reload,
}

pub fn access(sql: &[u8]) -> Access {
    let head = String::from_utf8_lossy(&sql[..sql.len().min(200)]).to_lowercase();
    if !["grant", "revoke", "user", "role", "privileges"].iter().any(|w| head.contains(w)) {
        return Access::Same;
    }
    let sc = scan(sql, false);
    let toks = &sc.toks[..];
    let w = |i: usize| toks.get(i).filter(|t| t.t == T::Word).map(|t| lower(sql, t)).unwrap_or_default();
    let last = |x: &str| toks.iter().rposition(|t| t.t == T::Word && word_eq(sql, t, x));
    // Names of accounts from here on. What follows a name does not matter, up to the next comma.
    let names = |from: Option<usize>, more: &str| {
        let Some(from) = from.filter(|_| !sc.broken) else { return Access::Unclear };
        let (mut out, mut expect) = (vec![], true);
        for t in &toks[from.min(toks.len())..] {
            let word = t.t == T::Word;
            if t.t == T::P(b',') || word && !more.is_empty() && word_eq(sql, t, more) {
                expect = true;
            } else if std::mem::take(&mut expect) {
                let raw = String::from_utf8_lossy(t.text(sql)).into_owned();
                let name = match t.t {
                    T::Word if ["current_user", "current_role", "public"].iter().any(|x| word_eq(sql, t, x)) => None,
                    T::Word => Some(raw),
                    T::Ident => Some(original(sql, t)),
                    T::Str | T::DStr if raw.len() > 2 && !raw.contains('\\') => {
                        let q = &raw[..1];
                        Some(raw[1..raw.len() - 1].replace(&q.repeat(2), q))
                    }
                    _ => None,
                };
                match name {
                    Some(n) => out.push(n),
                    None => return Access::Unclear,
                }
            }
        }
        if out.is_empty() { Access::Unclear } else { Access::Less(out) }
    };
    let skip = |mut i: usize| {
        while matches!(w(i).as_str(), "if" | "exists") {
            i += 1;
        }
        Some(i)
    };
    let account = |i: usize| matches!(w(i).as_str(), "user" | "role");
    match w(0).as_str() {
        "grant" => Access::More,
        "revoke" => names(last("from").map(|i| i + 1), ""),
        "flush" if last("privileges").is_some() => Access::Reload,
        "drop" if account(1) => names(skip(2), ""),
        "create" if account(1) => Access::More,
        "create" if w(1) == "or" && account(3) => names(skip(4), ""),
        "rename" if w(1) == "user" => names(Some(2), "to"),
        // New sessions start with other roles.
        "alter" if w(1) == "user" && last("default").is_some() && last("role").is_some() => names(skip(2), ""),
        "set" if w(1) == "default" && w(2) == "role" => names(last("to").or(last("for")).map(|i| i + 1), ""),
        _ => Access::Same,
    }
}

/// The tables whose content, or meaning, a statement from the binary log changes. None = could be any.
pub fn changed_tables(sql: &[u8], db: &str) -> Option<Vec<String>> {
    let sc = scan(sql, false);
    let toks = &sc.toks[..];
    let w = |i: usize| toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    let full = |t: String| if t.contains('.') { t } else { format!("{}.{t}", db.to_lowercase()) };
    // The name at this position, and the position after it.
    let name = |i: usize| -> Option<(String, usize)> {
        let one = |i: usize| {
            let t = toks.get(i).filter(|t| matches!(t.t, T::Word | T::Ident))?;
            Some(original(sql, t).to_lowercase())
        };
        let a = one(i)?;
        if toks.get(i + 1).is_some_and(|t| t.t == T::P(b'.')) {
            return Some((format!("{a}.{}", one(i + 2)?), i + 3));
        }
        Some((full(a), i + 1))
    };
    let skip = |mut i: usize, words: &[&str]| {
        while words.contains(&w(i).as_str()) {
            i += 1;
        }
        i
    };
    let has = |x: &str| toks.iter().any(|t| t.t == T::Word && word_eq(sql, t, x));
    if sc.broken {
        return None;
    }
    if toks.is_empty() {
        return Some(vec![]);
    }
    let first = w(0);
    match first.as_str() {
        "grant" | "revoke" | "analyze" | "optimize" | "repair" | "flush" | "set" | "check" | "install"
        | "uninstall" => Some(vec![]),
        "insert" | "update" | "delete" | "replace" | "with" | "load" => match effect(sql, toks) {
            Effect::Write(Some(t)) => Some(t.into_iter().map(full).collect()),
            _ => None,
        },
        "truncate" => Some(vec![name(skip(1, &["table"]))?.0]),
        "create" | "alter" | "drop" => {
            // What is it about? The first of these words.
            let kinds = [
                "table",
                "view",
                "index",
                "user",
                "role",
                "database",
                "schema",
                "trigger",
                "event",
                "server",
                "tablespace",
                "sequence",
                "function",
                "procedure",
                "package",
            ];
            let at = toks.iter().position(|t| t.t == T::Word && kinds.iter().any(|k| word_eq(sql, t, k)))?;
            match w(at).as_str() {
                "index" | "user" | "role" | "trigger" | "event" | "server" | "tablespace" => Some(vec![]),
                "database" | "schema" if first != "drop" => Some(vec![]),
                "table" | "view" if first == "alter" && (has("rename") || has("exchange")) => None,
                "table" | "view" => {
                    let mut out = vec![];
                    let mut i = skip(at + 1, &["if", "not", "exists"]);
                    loop {
                        let (n, next) = name(i)?;
                        out.push(n);
                        if first != "drop" || toks.get(next).is_none_or(|t| t.t != T::P(b',')) {
                            return Some(out);
                        }
                        i = next + 1;
                    }
                }
                _ => None,
            }
        }
        "rename" if matches!(w(1).as_str(), "table" | "tables") => {
            let mut out = vec![];
            let mut i = skip(2, &["if", "exists"]);
            while i < toks.len() {
                if toks[i].t == T::P(b',') || w(i) == "to" && toks[i].t == T::Word {
                    i += 1;
                    continue;
                }
                let (n, next) = name(i)?;
                out.push(n);
                i = next;
            }
            Some(out)
        }
        "rename" if w(1) == "user" => Some(vec![]),
        _ => None,
    }
}

fn original(sql: &[u8], t: &Tok) -> String {
    let x = String::from_utf8_lossy(t.text(sql)).into_owned();
    if t.t == T::Ident { x[1..x.len() - 1].replace("``", "`") } else { x }
}

/// What SET NAMES does depends on these, so it matters which came first.
pub const AROUND_NAMES: &[&str] = &["character_set_collations", "default_collation_for_utf8mb4"];

fn set_effect(sql: &[u8], toks: &[Tok]) -> Effect {
    let mut vars = vec![];
    let (mut opaque, mut hint) = (false, None);
    let body = &toks[1..];
    let head = body.first().map(|t| lower(sql, t)).unwrap_or_default();
    if matches!(head.as_str(), "statement") {
        return Effect::Write(None); // MariaDB: SET STATEMENT ... FOR <any statement>
    }
    if matches!(head.as_str(), "password" | "transaction" | "default" | "resource") {
        return Effect::None;
    }
    let raw = |p: &[Tok]| String::from_utf8_lossy(&sql[p[0].s as usize..p[p.len() - 1].e as usize]).into_owned();
    if head == "role" {
        return Effect::Set {
            vars: vec![SetVar { name: "role".into(), sql: format!("SET {}", raw(body)), chained: false }],
            opaque,
            hint: None,
        };
    }
    let mut depth = 0;
    for part in body.split(|t| {
        match t.t {
            T::P(b'(') => depth += 1,
            T::P(b')') => depth -= 1,
            _ => {}
        }
        depth == 0 && t.t == T::P(b',')
    }) {
        if part.is_empty() {
            continue;
        }
        let mut p = 0;
        let mut name = lower(sql, &part[0]);
        if part[0].t == T::UserVar {
            if name == "@sqlcache" {
                let from = part.iter().position(|t| t.t == T::P(b'=')).map_or(part.len(), |i| i + 1);
                hint = Some(session_value(sql, &part[from..]));
            }
            continue; // statements reading user variables are never cached
        }
        if matches!(name.as_str(), "global" | "persist" | "persist_only") {
            continue;
        }
        if matches!(name.as_str(), "session" | "local") && part.len() > 1 {
            p = 1;
            name = lower(sql, &part[1]);
            if name == "transaction" {
                continue;
            }
        }
        if let Some(x) = name.strip_prefix("@@") {
            let x = x.to_string();
            let mut x = x.as_str();
            if ["global.", "persist.", "persist_only."].iter().any(|g| x.starts_with(g)) {
                continue;
            }
            x = x.strip_prefix("session.").or(x.strip_prefix("local.")).unwrap_or(x);
            name = x.to_string();
        }
        if name == "autocommit" {
            continue; // visible in the server status flags
        }
        if name == "names" || name == "charset" || (name == "character" && part.len() > p + 1) {
            name = "names".into();
        }
        let val = &part[p + 1..];
        opaque |= val.iter().any(|t| t.t == T::UserVar);
        // With it, "WHERE id IS NULL" finds the last inserted row, once.
        opaque |= name == "sql_auto_is_null" && !val.last().is_some_and(|t| t.text(sql) == b"0");
        let chained =
            AROUND_NAMES.contains(&name.as_str()) || val.iter().any(|t| matches!(t.t, T::SysVar | T::P(b'(')));
        vars.push(SetVar { name, sql: format!("SET {}", raw(part)), chained });
    }
    Effect::Set { vars, opaque, hint }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn boundaries() {
        let b = |q: &str| boundary(&scan(q.as_bytes(), false).digest_text(q.as_bytes()));
        let begin = |snapshot| Some(Boundary::Begin { snapshot });
        assert_eq!([b("BEGIN"), b("begin work;"), b("start transaction read write")], [begin(false); 3]);
        assert_eq!(b("START TRANSACTION WITH CONSISTENT SNAPSHOT, READ ONLY"), begin(true));
        assert_eq!([b("commit"), b("COMMIT WORK AND CHAIN")], [Some(Boundary::Commit); 2]);
        assert_eq!([b("rollback"), b("ROLLBACK AND NO CHAIN")], [Some(Boundary::Rollback); 2]);
        let none = ["rollback to s", "rollback work to savepoint s", "start replica", "begin not atomic select 1; end"];
        assert_eq!(none.map(b), [None; 4]);
        assert_eq!(b("set transaction isolation level read committed"), Some(Boundary::Level("READ COMMITTED", false)));
        let s = "SET SESSION TRANSACTION READ ONLY, ISOLATION LEVEL Serializable";
        assert_eq!(b(s), Some(Boundary::Level("SERIALIZABLE", true)));
        assert_eq!(
            [b("set global transaction isolation level serializable"), b("set transaction read only")],
            [None; 2]
        );
    }
    #[test]
    fn what_stays_in_a_session() {
        for (q, yes) in [
            ("select get_lock('a', 1)", true),
            ("SELECT pg_advisory_lock(1)", true),
            ("listen x", true),
            ("declare c cursor with hold for select 1", true),
            ("declare c cursor for select 1", false),
            ("select pg_advisory_xact_lock(1)", false),
            ("select 'get_lock'", false),
        ] {
            assert_eq!(sh(q).keeps, yes, "{q}");
        }
    }
    fn sh(q: &str) -> Shape {
        shape(q.as_bytes(), &scan(q.as_bytes(), false))
    }
    fn tb(q: &str) -> String {
        let s = sh(q);
        assert!(!s.tables_unknown, "{q}");
        s.tables.join(" ")
    }
    fn dg(q: &str) -> u64 {
        scan(q.as_bytes(), false).digest(q.as_bytes())
    }
    fn txt(q: &str) -> String {
        scan(q.as_bytes(), false).digest_text(q.as_bytes())
    }
    fn ef(q: &str) -> Vec<Effect> {
        effects(q.as_bytes(), &scan(q.as_bytes(), false))
    }

    #[test]
    fn table_extraction() {
        for (q, want) in [
            ("select * from t", "t"),
            ("SELECT * FROM `My``T` x, db.B AS y, (select 1 from c) z, d", "b c d my`t"),
            ("select a, b from t1 join t2 on t1.a=t2.b, t3 where x in (1,2)", "t1 t2 t3"),
            ("select a from t use index (i1,i2), u order by a, b", "t u"),
            ("select a from t use index for join (i1), u", "t u"),
            ("select extract(year from d), trim(both 'x' from y) from t", "t"),
            ("select substring(a from 2 for 3) from t", "t"),
            ("select * from (a, b) left join (c join d on 1) on 1", "a b c d"),
            ("select * from a where x = (select max(y) from b) and z in (select 1 from c, d)", "a b c d"),
            ("select 1 from a union select 2 from b", "a b"),
            ("with x as (select * from a), y (c1) as (select * from x) select * from x, y, b", "a b"),
            ("with t as (select * from t) select * from t", "t"),
            ("with recursive t as (select 1 union all select * from t) select * from t", ""),
            // A name from WITH means the table again outside of its query, and before its definition.
            ("select * from (with t as (select 1) select * from t) x join t on 1", "t"),
            (
                "select (select max(a) from t), (with recursive t as (select 1 union all select * from t) select 1 from t)",
                "t",
            ),
            (
                "with recursive w as (select * from t union all select * from w), t as (select * from w) select * from t",
                "t",
            ),
            ("with t as (select 1), u as (select * from t) select * from (select * from t) x, u", ""),
            ("select * from json_table('[1]', '$[*]' columns (a int path '$')) j, t", "t"),
            ("select * from a, lateral (select * from b) x", "a b"),
            ("select 1 from dual", ""),
            ("table t1", "t1"),
            ("insert into t (a,b) values (1,2) on duplicate key update a=values(a)", "t"),
            ("insert ignore into db.t select * from s", "db.t s"),
            ("insert t(a) values (1)", "t"),
            ("replace t set a=1", "t"),
            ("update a, b set a.x=b.y where 1", "a b"),
            ("update low_priority ignore a set x=1, y=2", "a"),
            ("delete t1 from t1 join t2 on 1", "t1 t2"),
            ("delete from a using t1 as a join t2 using (id), t3 where convert(a.x using utf8mb4) = 'x'", "a t1 t2 t3"),
            ("with c as (select 1) delete from a using t1 a join c on 1", "a t1"),
            ("select replace(a,'x','y'), insert(a,1,1,'x') from t for update", "t"),
            ("select t.from_date, t.`from` from t partition (p0,p1) as z, q", "q t"),
            ("select a from t1 straight_join t2", "t1 t2"),
            ("select count(*) over (partition by a order by b) from t window w as (order by a)", "t"),
            ("select /*! straight_join */ a from t /*!50000 use index (x) */, u", "t u"),
        ] {
            let want: String = want.replace("b c d my`t", "c d db.b my`t");
            assert_eq!(tb(q), want, "{q}");
        }
        assert!(sh("select * from \"t\"").tables_unknown);
        assert!(sh("select * from { oj a left join b on 1 }").tables_unknown);
    }

    #[test]
    fn digests() {
        assert_eq!(dg("SELECT a FROM t WHERE id = 5"), dg("select a  from t where id='x' -- hi"));
        assert_eq!(dg("select 1 from t where id in (1,2,3)"), dg("select 1 from t where id in (?)"));
        assert_ne!(dg("select a from t"), dg("select b from t"));
        assert_eq!(
            txt("select a.b, 'x' from t where id in (1, 2) and c = -1.5e-3"),
            "select a.b, ? from t where id in (?) and c = - ?"
        );
        assert_eq!(txt("select ?, a from t"), "select ?, a from t");
        assert_eq!(
            txt("select count(*) from t where a in(1) and b in (2)"),
            "select count(*) from t where a in(?) and b in (?)"
        );
        assert_eq!(txt("select 'it''s \\' ok', x from t1.t2"), "select ?, x from t1.t2");
    }

    #[test]
    fn blocks() {
        for (q, want) in [
            ("select a from t for update", Some(Block::LockingRead)),
            ("select a from t for share", Some(Block::LockingRead)),
            ("select a from t lock in share mode", Some(Block::LockingRead)),
            ("select @a from t", Some(Block::SessionVariable)),
            ("select @@version", Some(Block::SessionVariable)),
            ("select a into outfile '/x' from t", Some(Block::SelectInto)),
            ("select last_insert_id()", Some(Block::SessionFunction)),
            ("select current_user", Some(Block::SessionFunction)),
            ("select sql_calc_found_rows * from t", Some(Block::CalcFoundRows)),
            ("select 1; select 2", Some(Block::MultiStatement)),
            ("select 'for update', `for` , user from t;", None),
            ("select t.user, sleep from t", None),
            ("insert into t values (1)", Some(Block::NotSelect)),
            ("with x as (select 1) delete from t", Some(Block::NotSelect)),
            ("(select 1) union (select 2)", None),
            ("select 'unterminated", Some(Block::Unparsed)),
            ("select /*!50000 sleep(1) */ from t", Some(Block::SessionFunction)),
        ] {
            assert_eq!(sh(q).block, want, "{q}");
        }
        assert!(sh("select now()").nondeterministic);
        assert!(sh("select CURRENT_TIMESTAMP").nondeterministic);
        assert!(!sh("select t.now from t").nondeterministic);
    }

    #[test]
    fn backslashes() {
        let q = b"select '\\' , sleep(1), '";
        assert!(!scan(q, false).broken);
        let q2 = b"select '\\', sleep(1)";
        assert_eq!(shape(q2, &scan(q2, true)).block, Some(Block::SessionFunction));
    }

    #[test]
    fn cache_hints_are_removed() {
        for (q, ttl, want) in [
            ("select /*+ sqlcache: ttl=5s */ 1", Some(5000), Some("select   1")),
            ("select/*+sqlcache:off*/1", Some(0), Some("select 1")),
            (
                "select /*+ ;cache_ttl=250 */ /*+ MAX_EXECUTION_TIME(9) */ 1",
                Some(250),
                Some("select   /*+ MAX_EXECUTION_TIME(9) */ 1"),
            ),
            ("select /*+ MAX_EXECUTION_TIME(9) */ 1", None, None),
            ("select /* sqlcache: ttl=5s */ 1", Some(5000), None),
            ("select '/*+ sqlcache: ttl=5s */'", None, None),
            ("select /*+ sqlcache: ttl=5s */ 'x", Some(5000), None),
        ] {
            let s = scan(q.as_bytes(), false);
            assert_eq!(s.directive.and_then(|d| d.ttl_ms), ttl, "{q}");
            let got = s.without_hints(format!("\x03{q}").as_bytes()).map(|v| String::from_utf8(v).unwrap());
            assert_eq!(got, want.map(|w| format!("\x03{w}")), "{q}");
        }
    }

    #[test]
    fn comments_and_directives() {
        let q = "select /* sqlcache: ttl=1.5s, prefetch=off */ a from t /* trace=1 */";
        let s = scan(q.as_bytes(), false);
        assert_eq!(s.directive, Some(Directive { ttl_ms: Some(1500), prefetch: Some(false), ..Default::default() }));
        let c: String = s.canon.iter().map(|&(a, b)| &q[a as usize..b as usize]).collect();
        assert_eq!(c, "select  a from t ");
        let s = scan(b"/*+ ;cache_ttl=250 */ select 1", false);
        assert_eq!(s.directive.unwrap().ttl_ms, Some(250));
        let s = scan(b"select /*+ MAX_EXECUTION_TIME(5) */ 1", false);
        assert_eq!((s.directive, s.canon.len()), (None, 1));
        assert_eq!(scan(b"/* sqlcache: off */ select 1", false).directive.unwrap().ttl_ms, Some(0));
        let q = "-- sqlcache: ttl=2s\n\nselect a -- other\nfrom t";
        let s = scan(q.as_bytes(), false);
        assert_eq!((s.directive.unwrap().ttl_ms, s.cut.len()), (Some(2000), 0));
        let d = scan(b"/* sqlcache: ttl=10m, min_ttl=5s */ select 1", false).directive.unwrap();
        assert_eq!((d.ttl_ms, d.min_ttl_ms), (Some(600_000), Some(5_000)));
    }

    #[test]
    fn a_comment_separates() {
        let key = |q: &str| {
            let mut h = blake3::Hasher::new();
            scan(q.as_bytes(), false).canon(&mut h, q.as_bytes());
            h.finalize()
        };
        assert_ne!(key("select a/**/b from t"), key("select ab from t"));
        assert_ne!(key("select 'a'/**/'b'"), key("select 'a''b'"));
        assert_eq!(key("select a/* 1 */from t"), key("select a/* 2 */from t"));
        assert_eq!(key("/* 1 */ select a from t /* 1 */"), key("select a from t"));
    }

    #[test]
    fn statements_in_the_binary_log() {
        let v = |q: &str| changed_tables(q.as_bytes(), "Db").map_or("any".into(), |t| t.join(" "));
        for (q, want) in [
            ("CREATE TABLE T (a int, key (a))", "db.t"),
            ("create table if not exists `x`.`My t` like y", "x.my t"),
            ("create temporary table a (b int)", "db.a"),
            ("CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`%` SQL SECURITY DEFINER VIEW `v` AS select 1", "db.v"),
            ("create or replace view o.v as select * from t", "o.v"),
            ("DROP TABLE IF EXISTS `a`, b.c /* generated by server */", "db.a b.c"),
            ("drop view v", "db.v"),
            ("alter table t add column x int", "db.t"),
            ("alter table t rename to u", "any"),
            ("alter table t exchange partition p with table u", "any"),
            ("rename table t to _t_old, `_t_new` to t", "db.t db._t_old db._t_new db.t"),
            ("truncate table t", "db.t"),
            ("truncate o.t", "o.t"),
            ("create index i on t (a)", ""),
            ("create user a identified by 'x'", ""),
            ("grant all on *.* to a", ""),
            ("create database x", ""),
            ("drop database x", "any"),
            ("create function f() returns int return 1", "any"),
            ("create definer=`a`@`b` trigger x before insert on t for each row set @a=1", ""),
            ("insert into t select * from u", "db.t db.u"),
            ("something new", "any"),
            ("# Dummy event replacing event type 160", ""),
        ] {
            assert_eq!(v(q), want, "{q}");
        }
    }

    #[test]
    fn privileges_in_the_binary_log() {
        let less = |v: &[&str]| Access::Less(v.iter().map(|s| s.to_string()).collect());
        for (q, want) in [
            ("GRANT SELECT ON *.* TO `a`@`%`", Access::More),
            ("CREATE USER 'a'@'%' IDENTIFIED WITH 'x' AS 'from'", Access::More),
            ("REVOKE SELECT ON `d`.`from` FROM `a`@`%`", less(&["a"])),
            (
                "revoke select (a, b), insert on t from a@localhost, 'B b'@'10.%' ignore unknown user",
                less(&["a", "B b"]),
            ),
            ("REVOKE IF EXISTS `r`@`%` FROM `a`@`%`,`b`@`%`", less(&["a", "b"])),
            ("revoke all on *.* from current_user()", Access::Unclear),
            ("revoke select on d.* from public", Access::Unclear),
            ("revoke select on d.* from ''@'%'", Access::Unclear),
            ("DROP USER IF EXISTS 'it''s'@'%', b", less(&["it's", "b"])),
            ("drop role r", less(&["r"])),
            ("create or replace user a@h identified by 'x', b", less(&["a", "b"])),
            ("rename user a to b, 'c'@'h' to d", less(&["a", "b", "c", "d"])),
            ("SET DEFAULT ROLE `r`@`%` TO `a`@`%`, b", less(&["a", "b"])),
            ("set default role none for a", less(&["a"])),
            ("alter user a@h default role r, s", less(&["a", "s"])),
            ("ALTER USER 'a'@'%' ACCOUNT LOCK", Access::Same),
            ("FLUSH PRIVILEGES", Access::Reload),
            ("create view user as select 1", Access::Same),
            ("insert into role values (1)", Access::Same),
        ] {
            assert_eq!(access(q.as_bytes()), want, "{q}");
        }
    }

    #[test]
    fn hints_of_a_session() {
        let h = |q: &str| match ef(q).remove(0) {
            Effect::Set { hint, vars, opaque: false } if vars.is_empty() => hint,
            e => panic!("{e:?}"),
        };
        let ttl = |t| Directive { ttl_ms: Some(t), ..Default::default() };
        assert_eq!(h("SET @sqlcache = 'ttl=30s'"), Some(Some(ttl(30_000))));
        assert_eq!(h("set @a=1, @SQLCache := \"off\", @b=(1,2)"), Some(Some(ttl(0))));
        let all = Directive { min_ttl_ms: Some(500), prefetch: Some(false), ..ttl(2_000) };
        assert_eq!(h("SET @sqlcache='ttl=2s, min_ttl=500ms, prefetch=off, refresh'"), Some(Some(all)));
        for q in ["''", "NULL", "concat('ttl=', '3s')", "@x", "?", "7", "'nonsense'"] {
            assert_eq!(h(&format!("SET @sqlcache = {q}")), Some(None), "{q}");
        }
        assert_eq!(h("SET @sqlcache2 = 'ttl=30s'"), None);
    }

    #[test]
    fn session_effects() {
        let v = |q: &str| match &ef(q)[0] {
            Effect::Set { vars, opaque, .. } => (
                vars.iter()
                    .map(|v| format!("{}{}", v.name, if v.chained { "+" } else { "" }))
                    .collect::<Vec<_>>()
                    .join(","),
                *opaque,
            ),
            e => panic!("{e:?}"),
        };
        assert_eq!(v("SET NAMES utf8mb4 COLLATE utf8mb4_bin"), ("names".into(), false));
        assert_eq!(v("SET character_set_collations='x=y'"), ("character_set_collations+".into(), false));
        let e = |q: &str| effects(q.as_bytes(), &scan(q.as_bytes(), false)).remove(0);
        for (q, opaque) in [("SET sql_auto_is_null=1", true), ("SET SESSION sql_auto_is_null = 0", false)] {
            assert!(matches!(e(q), Effect::Set { opaque: o, .. } if o == opaque), "{q}");
        }
        assert_eq!((e("begin"), e("BEGIN WORK")), (Effect::None, Effect::None));
        assert_eq!(e("begin not atomic insert into t values (1); end"), Effect::Opaque);
        assert_eq!(e("ANALYZE FORMAT=JSON UPDATE t SET a=1"), Effect::Write(None));
        assert_eq!(e("ANALYZE TABLE t"), Effect::None);
        assert_eq!(
            v("set session sql_mode='A,B', @@session.time_zone = '+00:00', autocommit=1, @x=1"),
            ("sql_mode,time_zone".into(), false)
        );
        assert_eq!(v("set sql_mode=(select concat(@@sql_mode, ',X')), a=1"), ("sql_mode+,a".into(), false));
        assert_eq!(v("SET SQL_MODE=@OLD_SQL_MODE"), ("sql_mode".into(), true));
        assert_eq!(v("set global x=1"), ("".into(), false));
        assert_eq!(ef("set transaction read only"), [Effect::None]);
        assert_eq!(ef("use `Db`"), [Effect::Use("Db".into())]);
        assert_eq!(ef("create temporary table if not exists x.Tmp (a int)"), [Effect::TempTable("tmp".into())]);
        assert_eq!(ef("update a set x=1; call p()"), [Effect::Write(Some(vec!["a".into()])), Effect::Opaque]);
        assert_eq!(ef("kill query 77"), [Effect::Kill(77)]);
    }
}
