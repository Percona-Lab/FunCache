//! The SQL of PostgreSQL, as far as the proxy has to understand it. See `crate::sql`.

use crate::mirror::Level;
use crate::sql::{Block, Kind, Scan, SetVar, Shape, T, Tok, ctes, find, kw_call, lower, num, parse_directive, word_eq};

fn word_start(c: u8) -> bool {
    c.is_ascii_alphabetic() || c == b'_' || c >= 0x80
}
fn word_part(c: u8) -> bool {
    word_start(c) || c.is_ascii_digit() || c == b'$'
}

/// Split into tokens. `backslash`: also ordinary strings have escapes (standard_conforming_strings = off).
pub fn scan(sql: &[u8], backslash: bool) -> Scan {
    let mut out = Scan {
        toks: Vec::with_capacity(32),
        directive: None,
        canon: Vec::with_capacity(2),
        cut: vec![],
        broken: false,
    };
    let n = sql.len();
    let (mut i, mut keep) = (0, 0);
    while i < n {
        let (c, s) = (sql[i], i);
        let t = match c {
            b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c => {
                i += 1;
                continue;
            }
            b'-' if sql.get(i + 1) == Some(&b'-') => {
                while i < n && !matches!(sql[i], b'\n' | b'\r') {
                    i += 1;
                }
                let dir = std::str::from_utf8(&sql[s + 2..i]).ok().and_then(parse_directive);
                out.directive = dir.or(out.directive);
                if s > keep {
                    out.canon.push((keep as u32, s as u32));
                }
                keep = i;
                continue;
            }
            b'/' if sql.get(i + 1) == Some(&b'*') => {
                let mut depth = 1;
                i += 2;
                while depth > 0 && i < n {
                    match &sql[i..(i + 2).min(n)] {
                        b"/*" => (depth, i) = (depth + 1, i + 2),
                        b"*/" => (depth, i) = (depth - 1, i + 2),
                        _ => i += 1,
                    }
                }
                if depth > 0 {
                    out.broken = true;
                    break;
                }
                let dir = std::str::from_utf8(&sql[s + 2..i - 2]).ok().and_then(parse_directive);
                out.directive = dir.or(out.directive);
                // Hints for the extension pg_hint_plan stay in the key.
                if dir.is_some() || sql[s + 2] != b'+' {
                    if s > keep {
                        out.canon.push((keep as u32, s as u32));
                    }
                    keep = i;
                }
                continue;
            }
            b'\'' | b'"' => {
                out.broken |= !quoted(sql, &mut i, c == b'\'' && backslash);
                if c == b'"' { T::Ident } else { T::Str }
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
            b'$' if sql.get(i + 1).is_some_and(u8::is_ascii_digit) => {
                i += 1;
                while i < n && sql[i].is_ascii_digit() {
                    i += 1;
                }
                T::Param
            }
            b'$' => {
                let tag = sql[i + 1..].iter().position(|c| !word_part(*c) || *c == b'$').map(|p| i + 1 + p);
                match tag.filter(|e| sql[*e] == b'$') {
                    Some(e) => {
                        let tag = &sql[i..=e];
                        match find(&sql[e + 1..], tag) {
                            Some(p) => i = e + 1 + p + tag.len(),
                            None => (i, out.broken) = (n, true),
                        }
                        T::Str
                    }
                    None => {
                        i += 1;
                        T::P(c)
                    }
                }
            }
            c if word_start(c) => {
                while i < n && word_part(sql[i]) {
                    i += 1;
                }
                let prefix = i - s == 1;
                match (c.to_ascii_lowercase(), &sql[i..]) {
                    (b'e', [b'\'', ..]) if prefix => {
                        out.broken |= !quoted(sql, &mut i, true);
                        T::Str
                    }
                    (b'b' | b'x' | b'n', [b'\'', ..]) if prefix => {
                        out.broken |= !quoted(sql, &mut i, backslash);
                        T::Str
                    }
                    // Names written with the numbers of their characters.
                    (b'u', [b'&', b'"', ..]) if prefix => {
                        out.broken = true;
                        T::Word
                    }
                    _ => T::Word,
                }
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

/// Go to the end of a quoted string or name. false = it does not end.
fn quoted(sql: &[u8], i: &mut usize, backslash: bool) -> bool {
    let q = sql[*i];
    *i += 1;
    while *i < sql.len() {
        if sql[*i] == b'\\' && backslash {
            *i += 2;
        } else if sql[*i] != q {
            *i += 1;
        } else if sql.get(*i + 1) == Some(&q) {
            *i += 2;
        } else {
            *i += 1;
            return true;
        }
    }
    *i = sql.len();
    false
}

/// These work without parentheses.
const TIME_WORDS: &[&str] = &["current_timestamp", "current_date", "current_time", "localtime", "localtimestamp"];
const SESSION_WORDS: &[&str] =
    &["current_user", "session_user", "user", "current_role", "current_catalog", "current_schema", "system_user"];
/// Another answer each time, but no other effect. (Of the built-in ones; the server is asked about the others.)
const CHANGING: &[&str] = &[
    "now",
    "clock_timestamp",
    "statement_timestamp",
    "transaction_timestamp",
    "timeofday",
    // The one with a single argument starts from today.
    "age",
    "random",
    "random_normal",
    "gen_random_uuid",
    "uuidv4",
    "uuidv7",
];
/// About the session, or with an effect on it.
const SESSION: &[&str] = &[
    "set_config",
    "current_setting",
    "current_schema",
    "current_schemas",
    "current_query",
    "current_database",
    "setseed",
    "nextval",
    "currval",
    "lastval",
    "setval",
    "txid_current",
    "txid_current_if_assigned",
    "txid_current_snapshot",
    "inet_client_addr",
    "inet_client_port",
    "inet_server_addr",
    "inet_server_port",
    "has_table_privilege",
    "has_schema_privilege",
    "row_security_active",
];
/// These functions run a query that is given as text, or read a table that is given by its name.
const HIDDEN: &[&str] = &["query_to_xml", "query_to_xmlschema", "query_to_xml_and_xmlschema", "ts_stat", "ts_rewrite"];
/// Of those that start with pg_, these are harmless.
const PG_PLAIN: &[&str] = &["pg_typeof", "pg_size_pretty", "pg_size_bytes", "pg_column_size", "pg_input_is_valid"];
/// Words that can stand before a parenthesis without being a function.
const NO_FUNCTION: &[&str] = &[
    "all",
    "and",
    "any",
    "array",
    "as",
    "between",
    "bit",
    "bpchar",
    "by",
    "case",
    "cast",
    "char",
    "character",
    "coalesce",
    "columns",
    "conflict",
    "cube",
    "dec",
    "decimal",
    "distinct",
    "do",
    "else",
    "except",
    "exists",
    "extract",
    "filter",
    "float",
    "from",
    "greatest",
    "group",
    "grouping",
    "having",
    "ilike",
    "in",
    "intersect",
    "interval",
    "into",
    "is",
    "join",
    "key",
    "lateral",
    "least",
    "like",
    "limit",
    "materialized",
    "not",
    "nullif",
    "numeric",
    "offset",
    "on",
    "only",
    "or",
    "order",
    "over",
    "overlay",
    "partition",
    "position",
    "returning",
    "rollup",
    "row",
    "select",
    "set",
    "sets",
    "some",
    "substring",
    "table",
    "then",
    "time",
    "timestamp",
    "timestamptz",
    "trim",
    "union",
    "unique",
    "using",
    "values",
    "varchar",
    "varying",
    "when",
    "where",
    "with",
    "within",
    "window",
    "count",
    "sum",
    "min",
    "max",
    "avg",
    "lower",
    "upper",
    "length",
    "abs",
    "round",
    "to_char",
    "unnest",
    "generate_series",
    "row_number",
    "rank",
    "json_agg",
    "jsonb_agg",
    "array_agg",
    "string_agg",
    "date_trunc",
    "concat",
    "replace",
];

/// Words that begin a statement which changes tables, also as a part of WITH.
fn changes(sql: &[u8], t: &Tok) -> bool {
    ["insert", "update", "delete", "merge"].iter().any(|w| word_eq(sql, t, w))
}

pub fn shape(sql: &[u8], sc: &Scan) -> Shape {
    let toks = &sc.toks[..];
    let word = |i: usize, w: &str| toks.get(i).is_some_and(|t| word_eq(sql, t, w));
    let first = toks.iter().find(|t| t.t != T::P(b'(')).map(|t| lower(sql, t)).unwrap_or_default();
    let mut kind = match first.as_str() {
        "select" | "with" | "table" | "values" => Kind::Select,
        "insert" | "update" | "delete" | "merge" | "truncate" | "alter" | "drop" | "create" | "copy" | "refresh" => {
            Kind::Write
        }
        "set" | "reset" => Kind::Set,
        _ => Kind::Other,
    };
    let mut block = None;
    let mut deny = |b: Block| {
        block.get_or_insert(b);
    };
    if sc.broken {
        deny(Block::Unparsed);
    }
    let (tables, mut unknown) = tables(sql, toks);
    let mut nondeterministic = false;
    let mut functions = vec![];
    for (i, t) in toks.iter().enumerate() {
        let after_dot = i > 0 && toks[i - 1].t == T::P(b'.');
        match t.t {
            T::P(b';') => deny(Block::MultiStatement),
            T::Word | T::Ident => {
                let w = lower(sql, t);
                let w = w.as_str();
                if kw_call(toks, i) {
                    let plain = t.t == T::Word && !after_dot;
                    if SESSION.contains(&w) || w.starts_with("pg_advisory") || w.starts_with("lo_") {
                        deny(Block::SessionFunction);
                    } else if w.starts_with("pg_") && !PG_PLAIN.contains(&w) {
                        // About the server and what it is doing, some with effects.
                        let read = ["pg_get_", "pg_relation", "pg_total", "pg_table", "pg_indexes", "pg_database"];
                        if read.iter().any(|p| w.starts_with(p)) {
                            nondeterministic = true;
                        } else {
                            deny(Block::SessionFunction);
                        }
                    } else if CHANGING.contains(&w) {
                        nondeterministic = true;
                    } else if HIDDEN.contains(&w) {
                        unknown = true;
                    }
                    if !(plain && (NO_FUNCTION.contains(&w) || CHANGING.contains(&w))) {
                        functions.push(w.to_string());
                    }
                }
                if t.t != T::Word || after_dot {
                    continue;
                }
                match w {
                    _ if SESSION_WORDS.contains(&w) => deny(Block::SessionFunction),
                    _ if TIME_WORDS.contains(&w) => nondeterministic = true,
                    "tablesample" => nondeterministic = true,
                    "graph_table" => unknown = true,
                    "into" if kind == Kind::Select => deny(Block::SelectInto),
                    "for" if ["update", "share", "no", "key"].iter().any(|x| word(i + 1, x)) => {
                        deny(Block::LockingRead)
                    }
                    _ if first == "with" && changes(sql, t) && i > 0 && matches!(toks[i - 1].t, T::P(b'(' | b')')) => {
                        kind = Kind::Write
                    }
                    _ => {}
                }
            }
            _ => {}
        }
    }
    // What belongs to this session only.
    if tables.iter().any(|t| t.starts_with("pg_temp")) {
        deny(Block::SessionFunction);
    }
    if kind != Kind::Select {
        block = Some(if block == Some(Block::MultiStatement) { Block::MultiStatement } else { Block::NotSelect });
    }
    functions.sort();
    functions.dedup();
    let pinned = kind == Kind::Select && crate::keys::pinned(sql, sc, false);
    let keeps = crate::sql::keeps(sql, toks);
    Shape { kind, tables, tables_unknown: unknown || sc.broken, block, functions, nondeterministic, pinned, keeps }
}

/// The name that starts at a token: its parts with dots between them, and the position of its last token.
fn name(sql: &[u8], toks: &[Tok], mut i: usize) -> Option<(String, usize)> {
    let is = |i: usize| toks.get(i).filter(|t| matches!(t.t, T::Word | T::Ident));
    let mut s = lower(sql, is(i)?);
    while toks.get(i + 1).is_some_and(|d| d.t == T::P(b'.')) {
        s = format!("{s}.{}", lower(sql, is(i + 2)?));
        i += 2;
    }
    Some((s, i))
}

/// Collect table names, as written. Returns (names, unsure).
fn tables(sql: &[u8], toks: &[Tok]) -> (Vec<String>, bool) {
    #[derive(Clone, Copy, Default)]
    struct Level {
        in_from: bool,
        expect: bool,
        /// FROM here belongs to EXTRACT(), TRIM(), ...
        inside: bool,
    }
    let word = |i: Option<usize>, w: &[&str]| {
        i.and_then(|i| toks.get(i)).is_some_and(|t| w.iter().any(|w| word_eq(sql, t, w)))
    };
    let mut st = vec![Level::default()];
    let mut found: Vec<(String, usize)> = vec![];
    // What is written is always a table, even if WITH defines the same name.
    let mut written = vec![];
    let mut unknown = false;
    let mut i = 0;
    while i < toks.len() {
        let t = toks[i];
        let lv = st.last_mut().unwrap();
        let before = i.checked_sub(1);
        match t.t {
            T::P(b'(') => {
                let inside = word(before, &["extract", "trim", "substring", "overlay", "position"]);
                let new = Level { in_from: lv.expect, expect: lv.expect, inside };
                lv.expect = false;
                st.push(new);
            }
            T::P(b')') => {
                if st.len() > 1 {
                    st.pop();
                }
            }
            T::P(b',') if lv.in_from => lv.expect = true,
            T::P(b';') => *lv = Level::default(),
            T::Str if lv.expect => (unknown, lv.expect) = (true, false),
            T::Word | T::Ident => {
                let kw = if t.t == T::Word { lower(sql, &t) } else { String::new() };
                let next_name = toks.get(i + 1).is_some_and(|n| matches!(n.t, T::Word | T::Ident));
                match kw.as_str() {
                    _ if i > 0 && toks[i - 1].t == T::P(b'.') => {}
                    // IS DISTINCT FROM compares.
                    "from" if word(before, &["distinct"]) && word(i.checked_sub(2), &["is", "not"]) => {}
                    "from" if !lv.inside => (lv.in_from, lv.expect) = (true, true),
                    "from" => {}
                    "join" => (lv.in_from, lv.expect) = (true, true),
                    // DELETE FROM a USING b, MERGE INTO a USING b; elsewhere a list of columns, an operator or a method.
                    "using" if next_name || toks.first().is_some_and(|t| changes(sql, t)) => {
                        (lv.in_from, lv.expect) = (true, true)
                    }
                    // FOR UPDATE, ON CONFLICT DO UPDATE, WHEN MATCHED THEN UPDATE and so on.
                    "update" if word(before, &["for", "key", "do", "then", "on"]) => *lv = Level::default(),
                    "insert" | "delete" if word(before, &["then"]) => *lv = Level::default(),
                    "update" | "into" | "table" | "truncate" | "copy" => (lv.in_from, lv.expect) = (kw != "into", true),
                    "only" | "lateral" if lv.expect => {}
                    // ROWS FROM (f(), g())
                    "rows" if lv.expect && word(Some(i + 1), &["from"]) => {}
                    "with" if word(Some(i + 1), &["ordinality", "time", "ties"]) => {}
                    "where" | "group" | "order" | "having" | "limit" | "offset" | "fetch" | "union" | "except"
                    | "intersect" | "window" | "select" | "set" | "values" | "for" | "returning" | "with" => {
                        (lv.in_from, lv.expect) = (false, false)
                    }
                    _ if lv.expect => {
                        lv.expect = false;
                        let Some((n, last)) = name(sql, toks, i) else {
                            unknown = true;
                            i += 1;
                            continue;
                        };
                        // A function, unless these are the columns of a table that is written.
                        let only = word(before, &["only"]) as usize;
                        let verb = |back: usize, w: &[&str]| word(i.checked_sub(back + only), w);
                        if verb(1, &["into", "update"]) || verb(1, &["from"]) && verb(2, &["delete"]) {
                            written.push(n);
                        } else if !kw_call(toks, last) || word(before, &["copy"]) {
                            found.push((n, i));
                        }
                        i = last;
                    }
                    _ => {}
                }
            }
            _ => {}
        }
        i += 1;
    }
    let ctes = ctes(sql, toks, true);
    let mut out: Vec<String> = found
        .into_iter()
        .filter(|(n, pos)| !ctes.iter().any(|(c, valid)| c == n && valid.contains(pos)))
        .map(|(n, _)| n)
        .collect();
    out.extend(written);
    out.sort();
    out.dedup();
    (out, unknown)
}

/// What a statement does to the session, or to data.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Fx {
    Set {
        var: SetVar,
        /// Until the end of the transaction.
        local: bool,
    },
    /// Back to the value of the login.
    Reset(String),
    ResetAll,
    DiscardAll,
    DropTemp,
    Begin,
    Commit,
    Rollback,
    /// To a savepoint.
    Undo,
    /// Tables written, as named; None = could be any.
    Write(Option<Vec<String>>),
    Temp(String),
    /// Runs code that we do not see.
    Anything,
    /// EXECUTE, DEALLOCATE: prepared statements have to exist. Then the one that ends; an empty name = all.
    Prepared(Option<String>),
}

/// One list per statement.
pub fn effects(sql: &[u8], sc: &Scan) -> Vec<Vec<Fx>> {
    sc.toks.split(|t| t.t == T::P(b';')).filter(|p| !p.is_empty()).map(|p| effect(sql, p)).collect()
}

fn effect(sql: &[u8], toks: &[Tok]) -> Vec<Fx> {
    let w = |i: usize| toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    let has = |x: &str| toks.iter().any(|t| word_eq(sql, t, x));
    let at = |x: &str| toks.iter().position(|t| word_eq(sql, t, x));
    let temp = |t: &Tok| ["temp", "temporary"].iter().any(|x| word_eq(sql, t, x));
    let written = || {
        let (t, unknown) = tables(sql, toks);
        Fx::Write((!unknown && !t.is_empty()).then_some(t))
    };
    let first = w(0);
    match first.as_str() {
        "begin" | "start" => vec![Fx::Begin],
        // Changes that were prepared, maybe by another session, become visible.
        "commit" if w(1) == "prepared" => vec![Fx::Write(None)],
        "rollback" if w(1) == "prepared" => vec![],
        "commit" | "end" => vec![Fx::Commit],
        "rollback" if has("to") => vec![Fx::Undo],
        // PREPARE TRANSACTION keeps the changes, but the session is as after a rollback of its settings, or a commit.
        "rollback" | "abort" => vec![Fx::Rollback],
        "set" => set(sql, toks).into_iter().collect(),
        "reset" => match w(1).as_str() {
            "all" => vec![Fx::ResetAll],
            "time" => vec![Fx::Reset("timezone".into())],
            "session" => vec![Fx::Reset("session_authorization".into())],
            _ => name(sql, toks, 1).map(|n| Fx::Reset(n.0)).into_iter().collect(),
        },
        "discard" => match w(1).as_str() {
            "all" => vec![Fx::DiscardAll],
            "temp" | "temporary" => vec![Fx::DropTemp],
            _ => vec![],
        },
        "call" | "do" => vec![Fx::Write(None), Fx::Anything],
        // Which statement is not known here. It can only be a query or a change of data.
        "execute" => vec![Fx::Prepared(None), Fx::Write(None)],
        "deallocate" => {
            let i = if w(1) == "prepare" { 2 } else { 1 };
            let all = word_eq(sql, toks.get(i).unwrap_or(&toks[0]), "all");
            vec![Fx::Prepared(Some(if all { String::new() } else { w(i) }))]
        }
        "explain" if has("analyze") && toks.iter().any(|t| changes(sql, t)) => vec![Fx::Write(None)],
        "create" if toks.iter().take(5).any(temp) => {
            let kind = ["table", "view", "sequence"].iter().filter_map(|k| at(k)).min();
            let mut i = kind.map_or(1, |k| k + 1);
            if w(i) == "if" {
                i += 3;
            }
            name(sql, toks, i).map(|n| Fx::Temp(last_part(&n.0))).into_iter().collect()
        }
        "select" | "with" | "table" | "values" | "insert" | "update" | "delete" | "merge" => {
            let mut out = vec![];
            if let Some(i) = at("into").filter(|_| first == "select") {
                let t = toks.get(i + 1).is_some_and(temp);
                let mut j = i + 1 + t as usize;
                while ["table", "unlogged"].contains(&w(j).as_str()) {
                    j += 1;
                }
                if let Some((n, _)) = name(sql, toks, j) {
                    out.push(if t { Fx::Temp(last_part(&n)) } else { Fx::Write(Some(vec![n])) });
                }
            }
            if first != "select" && toks.iter().any(|t| changes(sql, t)) {
                out.push(written());
            }
            if toks.iter().enumerate().any(|(i, t)| word_eq(sql, t, "set_config") && kw_call(toks, i)) {
                out.push(set_config(sql, toks));
            }
            out
        }
        "copy" => match name(sql, toks, 1) {
            Some((n, last)) => {
                let list = kw_call(toks, last);
                let after = if list { toks.iter().position(|t| t.t == T::P(b')')).unwrap_or(last) } else { last };
                if w(after + 1) == "from" { vec![Fx::Write(Some(vec![n]))] } else { vec![] }
            }
            // COPY (INSERT ... RETURNING ...) TO
            None if toks.iter().any(|t| changes(sql, t)) => vec![Fx::Write(None)],
            None => vec![],
        },
        "truncate" if has("cascade") => vec![Fx::Write(None)],
        "truncate" => vec![written()],
        "refresh" => {
            let i = if w(3) == "concurrently" { 4 } else { 3 };
            vec![Fx::Write(name(sql, toks, i).map(|n| vec![n.0]))]
        }
        "alter" | "drop" | "create" | "import" | "security" => vec![Fx::Write(None)],
        _ => vec![],
    }
}

/// What a statement does to the transaction, for the mirror.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum Bound {
    /// With an isolation level, if it names one.
    Begin(Level),
    /// `chain`: and start the next one.
    Commit {
        chain: bool,
    },
    Rollback {
        chain: bool,
    },
    /// The level of the current transaction.
    Level(&'static str),
    /// Of all later ones of the session. None = back to the default.
    Session(Level),
}

/// One for each statement, as `effects`.
pub fn bounds(sql: &[u8], sc: &Scan) -> Vec<Option<Bound>> {
    sc.toks.split(|t| t.t == T::P(b';')).filter(|p| !p.is_empty()).map(|p| bound(sql, p)).collect()
}
fn bound(sql: &[u8], toks: &[Tok]) -> Option<Bound> {
    let w = |i: usize| toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    let at = |x: &str| toks.iter().position(|t| word_eq(sql, t, x));
    let level = |text: &str| -> Level {
        ["SERIALIZABLE", "REPEATABLE READ", "READ COMMITTED", "READ UNCOMMITTED"]
            .into_iter()
            .find(|l| text.eq_ignore_ascii_case(l))
    };
    let named = || at("level").and_then(|i| level(&w(i + 1)).or_else(|| level(&format!("{} {}", w(i + 1), w(i + 2)))));
    let chain = || at("chain").is_some_and(|i| w(i - 1) != "no");
    Some(match w(0).as_str() {
        "begin" | "start" => Bound::Begin(named()),
        "commit" | "rollback" if w(1) == "prepared" => return None,
        "commit" | "end" => Bound::Commit { chain: chain() },
        "rollback" if at("to").is_some() => return None,
        "rollback" | "abort" => Bound::Rollback { chain: chain() },
        "set" if w(1) == "transaction" => Bound::Level(named()?),
        "set" if w(2) == "characteristics" => Bound::Session(Some(named()?)),
        "set" => {
            let i = if ["session", "local"].contains(&w(1).as_str()) { 2 } else { 1 };
            let value = toks.get(i + 2..)?;
            let text = value.iter().map(|t| lower(sql, t)).collect::<Vec<_>>().join(" ");
            let l = level(text.trim_matches('\''));
            match w(i).as_str() {
                "default_transaction_isolation" if w(1) != "local" => Bound::Session(l),
                "transaction_isolation" => Bound::Level(l?),
                _ => return None,
            }
        }
        "reset" if ["all", "default_transaction_isolation"].contains(&w(1).as_str()) => Bound::Session(None),
        _ => return None,
    })
}

pub fn last_part(n: &str) -> String {
    n.rsplit('.').next().unwrap_or(n).to_string()
}

/// Settings that change neither results nor their form.
fn harmless(name: &str) -> bool {
    ["application_name", "client_min_messages"].contains(&name)
        || name.starts_with("transaction_")
        || name.starts_with("default_transaction_")
        || name.starts_with("log_")
        // Except that of statement_timeout, for which we have to know of it.
        || name.ends_with("_timeout") && name != "statement_timeout"
}

fn set(sql: &[u8], toks: &[Tok]) -> Option<Fx> {
    let w = |i: usize| toks.get(i).map(|t| lower(sql, t)).unwrap_or_default();
    let mut i = 1;
    let local = w(1) == "local";
    if local || w(1) == "session" && w(2) != "characteristics" && w(2) != "authorization" {
        i = 2;
    }
    let (n, last) = match w(i).as_str() {
        "transaction" | "constraints" => return None,
        "session" if w(i + 1) == "characteristics" => return None,
        "session" => ("session_authorization".to_string(), i + 1),
        "time" if w(i + 1) == "zone" => ("timezone".into(), i + 1),
        "names" => ("client_encoding".into(), i),
        "role" => ("role".into(), i),
        _ => name(sql, toks, i)?,
    };
    if harmless(&n) {
        return None;
    }
    let value =
        if w(last + 1) == "to" || toks.get(last + 1).is_some_and(|t| t.t == T::P(b'=')) { last + 2 } else { last + 1 };
    let plain = toks.len() == value + 1 && toks[value].t == T::Word;
    if plain && (w(value) == "default" || w(value) == "none" && n == "role") {
        return Some(Fx::Reset(n));
    }
    let end = toks.last()?.e as usize;
    let text = String::from_utf8_lossy(&sql[toks[0].s as usize..end]).into_owned();
    Some(Fx::Set { var: SetVar { name: n, sql: text, chained: false }, local })
}

/// A query that does nothing but set_config(...) changes the session in a way that depends on its text only (and its
/// parameters, which the caller adds).
fn set_config(sql: &[u8], toks: &[Tok]) -> Fx {
    let mut local = true;
    for (i, t) in toks.iter().enumerate() {
        let call = kw_call(toks, i) && matches!(t.t, T::Word | T::Ident);
        if call && !word_eq(sql, t, "set_config") || word_eq(sql, t, "from") {
            return Fx::Anything;
        }
        if call {
            // The last argument.
            let mut depth = 0;
            let end = toks[i + 1..].iter().position(|t| {
                depth += (t.t == T::P(b'(')) as i32 - (t.t == T::P(b')')) as i32;
                depth == 0
            });
            local &= end.and_then(|e| toks.get(i + e)).is_some_and(|t| {
                word_eq(sql, t, "true") || matches!(t.text(sql).to_ascii_lowercase().as_slice(), b"'t'" | b"'true'")
            });
        }
    }
    let text = String::from_utf8_lossy(&sql[toks[0].s as usize..toks[toks.len() - 1].e as usize]).into_owned();
    Fx::Set { var: SetVar { name: "set_config".into(), sql: text, chained: true }, local }
}

/// Does this open a transaction? See `crate::sql::begins`.
pub fn begins(sql: &[u8], sc: &Scan) -> bool {
    sc.toks.first().is_some_and(|t| word_eq(sql, t, "begin") || word_eq(sql, t, "start"))
}

#[cfg(test)]
mod tests {
    use super::*;

    fn look(q: &str) -> Shape {
        shape(q.as_bytes(), &scan(q.as_bytes(), false))
    }
    fn reads(q: &str) -> String {
        let s = look(q);
        s.tables.join(" ") + if s.tables_unknown { " ?" } else { "" }
    }

    #[test]
    fn tokens() {
        let digest = |q: &str| {
            let s = scan(q.as_bytes(), false);
            (s.digest_text(q.as_bytes()), s.broken)
        };
        for (q, want) in [
            ("SELECT 'a\\' , $1, $x$ it's $y$ $x$, $$;$$, 1.5e3", "select ?"),
            ("select E'a\\'b', B'01', x'ff', 'it''s'", "select ?"),
            ("select a--b\n from t", "select a from t"),
            ("select a /* x /* y */ z */ from \"T\"", "select a from \"T\""),
            ("select a::text, b#>>'{x}' , c @> d", "select a::text, b # > > ?, c @ > d"),
            ("select a$1b, _x from t where i in ($1, $2, $3)", "select a$1b, _x from t where i in (?)"),
        ] {
            assert_eq!(digest(q), (want.to_string(), false), "{q}");
        }
        for q in ["select 'x", "select $a$ x $b$", "select /* /* */", "select \"x", "select U&\"\\0061\" from t"] {
            assert!(digest(q).1, "{q}");
        }
        // With escapes in ordinary strings, this one does not end.
        assert!(scan(b"select 'a\\'", true).broken);
        let q = b"select 1 -- sqlcache: ttl=5s\n+ 1 /* sqlcache: prefetch */";
        assert_eq!(scan(q, false).directive.unwrap().prefetch, Some(true));
        assert_eq!(scan(b"/* sqlcache: ttl=5s */ select 1", false).directive.unwrap().ttl_ms, Some(5000));
    }

    #[test]
    fn transactions() {
        let b = |q: &str| bounds(q.as_bytes(), &scan(q.as_bytes(), false));
        let one = |q: &str| b(q).pop().unwrap();
        const S: Level = Some("SERIALIZABLE");
        for (q, want) in [
            ("BEGIN", Bound::Begin(None)),
            ("begin isolation level repeatable read, read only;", Bound::Begin(Some("REPEATABLE READ"))),
            ("start transaction read only isolation level serializable", Bound::Begin(S)),
            ("end", Bound::Commit { chain: false }),
            ("commit and chain", Bound::Commit { chain: true }),
            ("rollback work and no chain", Bound::Rollback { chain: false }),
            ("abort", Bound::Rollback { chain: false }),
            ("set transaction isolation level read committed", Bound::Level("READ COMMITTED")),
            ("set local transaction_isolation = 'serializable'", Bound::Level("SERIALIZABLE")),
            ("SET SESSION CHARACTERISTICS AS TRANSACTION ISOLATION LEVEL SERIALIZABLE", Bound::Session(S)),
            ("set default_transaction_isolation to 'repeatable read'", Bound::Session(Some("REPEATABLE READ"))),
            ("set default_transaction_isolation to default", Bound::Session(None)),
            ("reset all", Bound::Session(None)),
        ] {
            assert_eq!(one(q), Some(want), "{q}");
        }
        for q in [
            "select 1",
            "rollback to savepoint a",
            "commit prepared 'x'",
            "set work_mem = '4MB'",
            "set transaction read only",
            "set",
            "set x",
        ] {
            assert_eq!(one(q), None, "{q}");
        }
        assert_eq!(b("begin; select 1; commit").iter().filter(|b| b.is_some()).count(), 2);
    }

    #[test]
    fn table_names() {
        for (q, want) in [
            (
                "select * from a, only b as x, lateral f(a.i) g, s.c join \"D\".\"e\"\"f\" on a.i = c.i, h where i in (select 1 from j)",
                "a b d.e\"f h j s.c",
            ),
            ("select extract(year from d), trim(both 'x' from y), substring(z from 2) from t", "t"),
            ("select a is distinct from b, a is not distinct from c from t", "t"),
            (
                "with recursive x as (select 1 from a union all select 1 from x), y(i) as materialized (select 1 from x) select * from x, y, z",
                "a z",
            ),
            // Outside of the query with the WITH, it is the table. With RECURSIVE, the order does not matter.
            ("select * from (with t as (select 1) select * from t) x join t on true", "t"),
            ("with recursive w as (select * from t), t as (select 1) select * from w", ""),
            ("with t as (select 1) insert into t select * from t", "t"),
            ("with t as (select 1 i) delete from only t using u where u.i = t.i", "t u"),
            ("with t as (select 1 i) update t set a = 2", "t"),
            ("with t as (select 1 i), x as (select * from t) select * from x for update", ""),
            ("select * from unnest(array[1]) with ordinality u(a, b), t", "t"),
            ("select * from rows from (f(1), g(2)) x, t", "t"),
            ("select * from a join b using (i) join c using (i), d", "a b c d"),
            ("select i from t order by i using <", "t"),
            ("table a", "a"),
            ("select count(*) from (select * from a) x full join (b cross join c) on true", "a b c"),
            ("select 1 from db.s.t for update of t", "db.s.t"),
            ("(select 1 from a) union (select 1 from b) limit 1", "a b"),
            ("select 1 from t tablesample system (1) where x like 'a' group by 1", "t"),
            ("select query_to_xml('select 1 from t', true, true, '')", " ?"),
        ] {
            assert_eq!(reads(q), want, "{q}");
        }
    }

    #[test]
    fn what_can_be_cached() {
        let why = |q: &str| look(q).block;
        for q in ["select 1", "values (1)", "table t", "with a as (select 1) select * from a", "select delete from t"] {
            assert_eq!(why(q), None, "{q}");
        }
        for (q, b) in [
            ("select * from t for no key update", Block::LockingRead),
            ("select * from t for key share", Block::LockingRead),
            ("select * into x from t", Block::SelectInto),
            ("with a as (delete from t returning *) select * from a", Block::NotSelect),
            ("with a as (select 1) insert into t select * from a", Block::NotSelect),
            ("select current_user", Block::SessionFunction),
            ("select nextval('s')", Block::SessionFunction),
            ("select pg_sleep(1)", Block::SessionFunction),
            ("select pg_catalog.pg_backend_pid()", Block::SessionFunction),
            ("select 1 from pg_temp.x", Block::SessionFunction),
            ("select 1; select 2", Block::MultiStatement),
            ("explain select 1", Block::NotSelect),
        ] {
            assert_eq!(why(q), Some(b), "{q}");
        }
        for q in ["select now()", "select current_date", "select random()", "select * from t tablesample system (1)"] {
            assert!(look(q).nondeterministic && look(q).block.is_none(), "{q}");
        }
        assert_eq!(look("select s.f(1), \"G\"(2), count(*), x::numeric(3) from h(1)").functions, ["f", "g", "h"]);
    }

    #[test]
    fn what_statements_do() {
        let fx = |q: &str| effects(q.as_bytes(), &scan(q.as_bytes(), false));
        let one = |q: &str| fx(q).concat();
        let set = |n: &str, q: &str, local| {
            vec![Fx::Set { var: SetVar { name: n.into(), sql: q.into(), chained: false }, local }]
        };
        for (n, q, local) in [
            ("search_path", "SET search_path TO a, b", false),
            ("timezone", "set time zone 'UTC'", false),
            ("timezone", "set local TimeZone = 'UTC'", true),
            ("role", "set session role joe", false),
            ("app.tenant", "set app.tenant = '7'", false),
            ("client_encoding", "set names 'latin1'", false),
            ("session_authorization", "set session authorization joe", false),
        ] {
            assert_eq!(one(q), set(n, q, local), "{q}");
        }
        for q in [
            "set application_name = 'x'",
            "set transaction isolation level serializable",
            "listen x",
            "rollback prepared 'x'",
        ] {
            assert_eq!(one(q), [], "{q}");
        }
        for q in ["commit prepared 'x'", "truncate t cascade"] {
            assert_eq!(one(q), [Fx::Write(None)], "{q}");
        }
        let w = |t: &[&str]| Fx::Write(Some(t.iter().map(|t| t.to_string()).collect()));
        for (q, want) in [
            ("reset all", Fx::ResetAll),
            ("set x to default", Fx::Reset("x".into())),
            ("set role none", Fx::Reset("role".into())),
            ("discard all", Fx::DiscardAll),
            ("start transaction", Fx::Begin),
            ("end", Fx::Commit),
            ("abort", Fx::Rollback),
            ("rollback to savepoint a", Fx::Undo),
            ("insert into s.t (a, b) select 1, 2 from u on conflict (a) do update set b = 1", w(&["s.t", "u"])),
            ("update only t set a = 1 from u where true", w(&["t", "u"])),
            ("delete from t using u, v where true", w(&["t", "u", "v"])),
            ("merge into t using (select 1 from u) s on true when matched then update set a = 1", w(&["t", "u"])),
            ("truncate a, b", w(&["a", "b"])),
            ("with x as (update t set a = 1 returning *) select * from x", w(&["t"])),
            ("copy t (a, b) from stdin", w(&["t"])),
            ("refresh materialized view concurrently v", w(&["v"])),
            ("create temp table if not exists x (a int)", Fx::Temp("x".into())),
            ("create temporary view pg_temp.v as select 1", Fx::Temp("v".into())),
            ("select 1 into temp x", Fx::Temp("x".into())),
            ("select 1 into x", w(&["x"])),
            ("drop table t", Fx::Write(None)),
            ("deallocate all", Fx::Prepared(Some("".into()))),
            ("deallocate prepare \"a\"", Fx::Prepared(Some("a".into()))),
        ] {
            assert_eq!(one(q), [want], "{q}");
        }
        assert_eq!(one("copy t to stdout"), []);
        assert_eq!(one("copy (select 1) to stdout"), []);
        assert_eq!(fx("begin; select 1; commit;").len(), 3);
        assert!(
            matches!(&one("select set_config('a.b', $1, true), set_config('c.d', 'x', 't')")[..], [Fx::Set { var, local: true }] if var.chained)
        );
        assert!(matches!(&one("select set_config('a.b', $1, $2)")[..], [Fx::Set { local: false, .. }]));
        assert_eq!(one("select set_config('a.b', f(), true)"), [Fx::Anything]);
        assert_eq!(one("select set_config('a.b', x, true) from t"), [Fx::Anything]);
    }
}
