//! FoundationDB: the state that proxies share (rules, flushes, changes, limits, list of proxies and cache nodes, statistics).
//! Results are not here but in the cache nodes, see `shared`.
//!
//! Layout below `<prefix>/<server group>/`:
//!   s/r/{u,t,q}/<name>     rules        s/f/{a,t/..,q/..}  flush times
//!   s/o/<rule>             its owner    s/e/<rule>             what was stopped in an emergency, see `owned`
//!   s/v                    version, watched by all proxies
//!   s/u/{g,u/<user>}       saved request units     s/t/<node>  its connections by user
//!   s/h/<hour><user>       usage: sums; s/m/{s,c}/<hour><user>: highest shared size and connections
//!   s/i/...                changes in the database, see `follow` and `announce`
//!   s/n/<node>             proxies      s/q/<node>/<digest> their statistics
//!   w/                     the server for writes that they have chosen, see `writer`
//! For all groups, below `<prefix>//`: m/n/<name> cache nodes, m/v version of this list, m/k their secret,
//!   p/n/<number>           which proxy has this number, see `elsewhere`
//!   p/q/<number><request>  questions for it    p/v/<number> how many, watched by it    p/a/<request> its answer
//! Versions up to 0.1 kept results in e/, l/, x/ and c/.

use crate::elsewhere::{Found, Question};
use crate::invalidate::News;
use crate::limiter::{Rate, Savings};
use crate::policy::{Change, Flushes, Rules};
use crate::shared::Record;
use crate::usage::{Hours, Used};
use crate::writer::Choice;
use anyhow::Result;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

/// What to change, from the rules and their version. May be asked several times.
pub type Decide<'a> = dyn Fn(&Rules, u64) -> Result<Vec<Change>> + Send + Sync + 'a;

pub type Changed = Pin<Box<dyn Future<Output = ()> + Send>>;

#[cfg(not(feature = "fdb"))]
pub use stub::Fdb;
#[cfg(not(feature = "fdb"))]
mod stub {
    use super::*;
    /// Built without FoundationDB: no value of this type exists.
    pub enum Fdb {}
    impl Fdb {
        pub fn open(_: &str, _: &str, _: u64, _: u64) -> Result<Self> {
            anyhow::bail!("this binary was built without FoundationDB support")
        }
        pub async fn server_version(&self) -> Result<String> {
            match *self {}
        }
        pub fn group(&self, _: &str) -> Self {
            match *self {}
        }
        pub async fn node_secret(&self) -> Result<[u8; 32]> {
            match *self {}
        }
        pub async fn join_list(&self, _: &mut Record) -> Result<()> {
            match *self {}
        }
        pub async fn claim_number(&self, _: u32) -> Result<u32> {
            match *self {}
        }
        pub async fn free_numbers(&self) -> Result<()> {
            match *self {}
        }
        pub async fn ask_proxy(&self, _: u32, _: &Question, _: std::time::Duration) -> Result<Option<Found>> {
            match *self {}
        }
        pub async fn answer_proxies(
            &self,
            _: u32,
            _: &(dyn Fn(&Question) -> Option<Found> + Send + Sync),
        ) -> Result<Changed> {
            match *self {}
        }
        pub async fn set_node(&self, _: &Record, _: bool) -> Result<bool> {
            match *self {}
        }
        pub async fn remove_node(&self, _: &Record) -> Result<()> {
            match *self {}
        }
        pub async fn follow_nodes(&self) -> Result<(Vec<Record>, Changed)> {
            match *self {}
        }
        pub async fn forget_results(&self) -> Result<()> {
            match *self {}
        }
        pub async fn load(&self) -> Result<(Rules, Flushes, u64, Changed)> {
            match *self {}
        }
        pub async fn draw(&self, _: &str, _: i64, _: &Rate) -> Result<(Savings, i64)> {
            match *self {}
        }
        pub async fn connections(
            &self,
            _: &str,
            _: &HashMap<String, u64>,
            _: u64,
        ) -> Result<Vec<(String, HashMap<String, u64>)>> {
            match *self {}
        }
        pub async fn add_usage(&self, _: &[(&(u32, String), &Used)]) -> Result<()> {
            match *self {}
        }
        pub async fn usage(&self, _: u32) -> Result<Hours> {
            match *self {}
        }
        pub async fn writer(&self) -> Result<(Option<Choice>, Changed)> {
            match *self {}
        }
        pub async fn choose_writer(&self, _: Option<&str>, _: &str, _: &str) -> Result<Option<Choice>> {
            match *self {}
        }
        pub async fn forget_usage(&self, _: u32) -> Result<()> {
            match *self {}
        }
        pub async fn change(&self, _: &[Change]) -> Result<()> {
            match *self {}
        }
        pub async fn edit(&self, _: &Decide<'_>) -> Result<Vec<Change>> {
            match *self {}
        }
        pub async fn groups(&self) -> Result<Vec<String>> {
            match *self {}
        }
        pub async fn purge(&self, _: Option<&str>) -> Result<bool> {
            match *self {}
        }
        pub async fn publish(&self, _: &str, _: Vec<u8>, _: Vec<(String, Vec<u8>)>) -> Result<()> {
            match *self {}
        }
        pub async fn nodes(&self) -> Result<Vec<Vec<u8>>> {
            match *self {}
        }
        pub async fn node_stats(&self) -> Result<Vec<Vec<u8>>> {
            match *self {}
        }
        pub async fn forget_node(&self, _: &str) -> Result<()> {
            match *self {}
        }
        pub async fn lead(&self) -> Result<bool> {
            match *self {}
        }
        pub async fn resign(&self) -> Result<()> {
            match *self {}
        }
        pub async fn reader_place(&self) -> Result<Option<Vec<u8>>> {
            match *self {}
        }
        pub async fn announce(&self, _: &[String], _: Option<&[u8]>, _: &[u8]) -> Result<bool> {
            match *self {}
        }
        pub async fn announce_writes(&self, _: &[String]) -> Result<()> {
            match *self {}
        }
        pub async fn follow(&self, _: u64) -> Result<(News, Changed)> {
            match *self {}
        }
    }
}

#[cfg(feature = "fdb")]
pub use real::{Fdb, client_version, library_version};
#[cfg(not(feature = "fdb"))]
pub fn library_version() -> Option<String> {
    None
}
#[cfg(not(feature = "fdb"))]
pub fn client_version() -> Option<String> {
    None
}
#[cfg(feature = "fdb")]
mod real {
    use super::*;
    use crate::config::Quota;
    use crate::invalidate::USER;
    use crate::owned::Stop;
    use crate::policy::{MAX_TTL_MS, QueryRule, TableRule, UserRule};
    use crate::stats::now_ms;
    use anyhow::Context;
    use foundationdb::options::{MutationType, TransactionOption as O};
    use foundationdb::{Database, FdbError, RangeOption, Transaction};
    use futures_util::TryStreamExt;
    use std::sync::{Arc, OnceLock};

    const LEASE_MS: u64 = 3_000;

    pub struct Fdb {
        db: Arc<Database>,
        /// Of the installation, and of the server group within it.
        root: String,
        prefix: String,
        node: u64,
        timeout_ms: i64,
    }

    static NETWORK: OnceLock<()> = OnceLock::new();

    type R<T> = Result<T, FdbError>;

    /// Run a transaction body until it commits, following FoundationDB's retry rules.
    macro_rules! retry {
        ($self:ident, $tr:ident, $body:expr) => {{
            let mut $tr = $self.trx()?;
            loop {
                let r: R<_> = async { $body }.await;
                $tr = match r {
                    Ok(v) => match $tr.commit().await {
                        Ok(_) => break Ok::<_, anyhow::Error>(v),
                        Err(e) => e.on_error().await?,
                    },
                    Err(e) => $tr.on_error(e).await?,
                };
            }
        }};
    }

    unsafe extern "C" {
        fn fdb_get_client_version() -> *const std::ffi::c_char;
    }
    fn network() {
        NETWORK.get_or_init(|| {
            // Called once per process. The network thread runs until the process exits, so the
            // guard is deliberately leaked; no transaction can outlive it.
            std::mem::forget(foundationdb::boot());
        });
    }
    /// The same for a process that does nothing else.
    pub fn library_version() -> Option<String> {
        network();
        client_version()
    }
    /// Of the library that the system has loaded. None if it is not used: it crashes if asked before it is set up.
    pub fn client_version() -> Option<String> {
        NETWORK.get()?;
        // Like "7.4.11,<commit>,<protocol>".
        let v = unsafe { std::ffi::CStr::from_ptr(fdb_get_client_version()) };
        Some(v.to_string_lossy().split(',').next()?.into())
    }

    /// A newer version may know more about a rule: what this one does not know is left out, instead of the whole rule.
    fn known<T: serde::de::DeserializeOwned>(v: &[u8]) -> Result<T, serde_json::Error> {
        let mut r = serde_json::from_slice(v);
        let Ok(mut all) = serde_json::from_slice::<serde_json::Value>(v) else { return r };
        while let Err(e) = &r {
            let text = e.to_string();
            let Some(name) = text.strip_prefix("unknown field `").and_then(|t| t.split('`').next()) else { break };
            if all.as_object_mut().and_then(|m| m.remove(name)).is_none() {
                break;
            }
            r = serde_json::from_value(all.clone());
        }
        r
    }

    impl Fdb {
        /// Of the servers; all of them if there are different ones.
        pub async fn server_version(&self) -> Result<String> {
            let t = self.db.create_trx()?;
            t.set_option(O::Timeout(5_000))?;
            let v = t.get(b"\xff\xff/status/json", true).await?.context("no status")?;
            let v: serde_json::Value = serde_json::from_slice(&v)?;
            let all = v["cluster"]["processes"].as_object().context("no processes")?;
            let all: std::collections::BTreeSet<_> = all.values().filter_map(|p| p["version"].as_str()).collect();
            anyhow::ensure!(!all.is_empty(), "no version");
            Ok(all.into_iter().collect::<Vec<_>>().join(", "))
        }
        pub fn open(cluster_file: &str, prefix: &str, node: u64, timeout_ms: u64) -> Result<Self> {
            network();
            anyhow::ensure!(std::path::Path::new(cluster_file).exists(), "no cluster file at {cluster_file}");
            let db = Database::from_path(cluster_file).with_context(|| format!("opening {cluster_file}"))?;
            Ok(Fdb {
                db: Arc::new(db),
                root: prefix.into(),
                prefix: prefix.into(),
                node,
                timeout_ms: timeout_ms as i64,
            })
        }

        /// The part of one server group.
        pub fn group(&self, name: &str) -> Self {
            Fdb { db: self.db.clone(), prefix: format!("{}/{name}", self.root), root: self.root.clone(), ..*self }
        }

        fn trx(&self) -> R<Transaction> {
            let t = self.db.create_trx()?;
            t.set_option(O::Timeout(self.timeout_ms))?;
            Ok(t)
        }

        fn k(&self, kind: &str, rest: &[u8]) -> Vec<u8> {
            let mut v = Vec::with_capacity(self.prefix.len() + 2 + kind.len() + rest.len());
            v.extend_from_slice(self.prefix.as_bytes());
            v.push(b'/');
            v.extend_from_slice(kind.as_bytes());
            v.extend_from_slice(rest);
            v
        }
        fn lease_value(&self) -> [u8; 16] {
            let mut v = [0; 16];
            v[..8].copy_from_slice(&self.node.to_be_bytes());
            v[8..].copy_from_slice(&(now_ms() + LEASE_MS).to_be_bytes());
            v
        }

        async fn range(
            &self,
            tr: &Transaction,
            begin: Vec<u8>,
            end: Vec<u8>,
            limit: usize,
        ) -> R<Vec<(Vec<u8>, Vec<u8>)>> {
            let mut o = RangeOption::from((begin, end));
            o.limit = (limit > 0).then_some(limit);
            o.mode = foundationdb::options::StreamingMode::WantAll;
            tr.get_ranges_keyvalues(o, true).map_ok(|kv| (kv.key().to_vec(), kv.value().to_vec())).try_collect().await
        }

        /// Take up to `want` of a tenant's request units.
        pub async fn draw(&self, name: &str, want: i64, r: &Rate) -> Result<(Savings, i64)> {
            let k = self.k("s/u/", name.as_bytes());
            retry!(self, tr, {
                // Other proxies draw at the same time: soon try again.
                tr.set_option(O::MaxRetryDelay(10))?;
                let old = tr.get(&k, false).await?.and_then(|v| postcard::from_bytes(&v).ok());
                let (s, got) = Savings::draw(old, now_ms(), want, r);
                tr.set(&k, &postcard::to_stdvec(&s).unwrap_or_default());
                Ok((s, got))
            })
        }

        /// Tell the others how many connections each user has here. Returns theirs, by proxy.
        pub async fn connections(
            &self,
            node: &str,
            mine: &HashMap<String, u64>,
            valid_ms: u64,
        ) -> Result<Vec<(String, HashMap<String, u64>)>> {
            let v = serde_json::to_vec(&(now_ms(), mine))?;
            let k = self.k("s/t/", node.as_bytes());
            let rows = retry!(self, tr, {
                tr.set(&k, &v);
                self.range(&tr, self.k("s/t/", b""), self.k("s/t0", b""), 0).await
            })?;
            let start = k.len() - node.len();
            let mut all = vec![];
            for (x, v) in rows.iter().filter(|(x, _)| *x != k) {
                let Ok((at, theirs)) = serde_json::from_slice::<(u64, HashMap<String, u64>)>(v) else { continue };
                if at + valid_ms > now_ms() {
                    all.push((String::from_utf8_lossy(&x[start..]).into_owned(), theirs));
                }
            }
            Ok(all)
        }

        /// Known to all proxies and cache nodes, made by the first that asks for it.
        pub async fn node_secret(&self) -> Result<[u8; 32]> {
            let mut new = [0; 32];
            aws_lc_rs::rand::fill(&mut new).ok().context("random numbers")?;
            let k = self.group("").k("m/k", b"");
            retry!(self, tr, {
                let old = tr.get(&k, false).await?.and_then(|v| v[..].try_into().ok());
                if old.is_none() {
                    tr.set(&k, &new);
                }
                Ok(old.unwrap_or(new))
            })
        }
        /// A number for this proxy that no other one has: the same as before, if possible. 0 = all are taken.
        pub async fn claim_number(&self, old: u32) -> Result<u32> {
            use crate::elsewhere::{LEASE_MS, NUMBERS};
            let all = self.group("");
            let key = |n: u32| all.k("p/n/", &(n as u16).to_be_bytes());
            let mut some = [0; 4];
            aws_lc_rs::rand::fill(&mut some).ok().context("random numbers")?;
            let some = u32::from_be_bytes(some);
            let now = now_ms();
            let taken = |v: &[u8]| v.len() == 16 && v[..8] != self.node.to_be_bytes() && number(&v[8..]) > now_ms();
            retry!(self, tr, {
                let mut n = old;
                if n == 0 || tr.get(&key(n), false).await?.is_some_and(|v| taken(&v)) {
                    let rows = self.range(&tr, all.k("p/n/", b""), all.k("p/n0", b""), 0).await?;
                    let used: std::collections::HashSet<_> =
                        rows.iter().filter(|r| taken(&r.1)).map(|r| r.0.clone()).collect();
                    let free = (0..NUMBERS - 1).map(|i| 1 + (some.wrapping_add(i)) % (NUMBERS - 1));
                    n = free.into_iter().find(|n| !used.contains(&key(*n))).unwrap_or(0);
                    if n == 0 {
                        return Ok(0);
                    }
                    // Of two proxies that choose the same, one tries again.
                    tr.get(&key(n), false).await?;
                    let of = |n: u32| all.k("p/q/", &(n as u16).to_be_bytes());
                    tr.clear_range(&of(n), &of(n + 1));
                }
                let v = [self.node.to_be_bytes(), (now + LEASE_MS).to_be_bytes()].concat();
                tr.set(&key(n), &v);
                // Answers that nobody has waited for.
                for (k, v) in self.range(&tr, all.k("p/a/", b""), all.k("p/a0", b""), 100).await? {
                    if number(v.get(..8).unwrap_or_default()) + LEASE_MS < now {
                        tr.clear(&k);
                    }
                }
                Ok(n)
            })
        }
        /// Those of this proxy.
        pub async fn free_numbers(&self) -> Result<()> {
            let all = self.group("");
            retry!(self, tr, {
                for (k, v) in self.range(&tr, all.k("p/n/", b""), all.k("p/n0", b""), 0).await? {
                    if v.get(..8) == Some(&self.node.to_be_bytes()) {
                        tr.clear(&k);
                    }
                }
                Ok(())
            })
        }
        /// Where does the proxy with this number have a connection? None = it has no such connection, or does not exist.
        pub async fn ask_proxy(&self, n: u32, q: &Question, wait: std::time::Duration) -> Result<Option<Found>> {
            let all = self.group("");
            let n = (n as u16).to_be_bytes();
            let mut request = [0; 8];
            aws_lc_rs::rand::fill(&mut request).ok().context("random numbers")?;
            let (ask, told) = (all.k("p/q/", &[&n[..], &request].concat()), all.k("p/a/", &request));
            let q = serde_json::to_vec(q)?;
            let watch = retry!(self, tr, {
                let holder = tr.get(&all.k("p/n/", &n), true).await?;
                if holder.is_none_or(|v| v.len() != 16 || number(&v[8..]) < now_ms()) {
                    return Ok(None);
                }
                tr.set(&ask, &q);
                tr.atomic_op(&all.k("p/v/", &n), &1u64.to_le_bytes(), MutationType::Add);
                Ok(Some(tr.watch(&told)))
            })?;
            let Some(watch) = watch else { return Ok(None) };
            let _ = tokio::time::timeout(wait, watch).await;
            let answer = retry!(self, tr, {
                let v = tr.get(&told, false).await?;
                tr.clear(&told);
                tr.clear(&ask);
                Ok(v.map(|v| v.to_vec()))
            })?;
            Ok(answer.and_then(|v| serde_json::from_slice(v.get(8..)?).ok()?))
        }
        /// Answer what others ask the proxy with this number. The returned future resolves when there are more questions.
        pub async fn answer_proxies(
            &self,
            n: u32,
            answer: &(dyn Fn(&Question) -> Option<Found> + Send + Sync),
        ) -> Result<Changed> {
            let all = self.group("");
            let n = (n as u16).to_be_bytes();
            let (from, to) = (all.k("p/q/", &n), all.k("p/q/", &[&n[..], &[0xff; 9]].concat()));
            retry!(self, tr, {
                for (k, v) in self.range(&tr, from.clone(), to.clone(), 0).await? {
                    let found = serde_json::from_slice(&v).ok().and_then(|q| answer(&q));
                    let text = serde_json::to_vec(&found).unwrap_or_default();
                    tr.set(&all.k("p/a/", &k[from.len()..]), &[&now_ms().to_be_bytes()[..], &text].concat());
                    tr.clear(&k);
                }
                let w = tr.watch(&all.k("p/v/", &n));
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                Ok(w)
            })
        }
        /// Add a cache node to the list. It takes the place of another process with the same name.
        pub async fn join_list(&self, r: &mut Record) -> Result<()> {
            let all = self.group("");
            let (k, first) = (all.k("m/n/", r.name().as_bytes()), r.clone());
            *r = retry!(self, tr, {
                let old = tr.get(&k, false).await?.and_then(|v| serde_json::from_slice::<Record>(&v).ok());
                let now = now_ms();
                // Later than the other one also if the clocks differ.
                let joined = old.map_or(now, |o| now.max(o.joined + 1));
                let new = Record { joined, seen: now, ..first.clone() };
                tr.set(&k, &serde_json::to_vec(&new).expect("a record can always be written"));
                tr.atomic_op(&all.k("m/v", b""), &1u64.to_le_bytes(), MutationType::Add);
                Ok(new)
            })?;
            Ok(())
        }
        /// Say that a node is still there. `news`: tell all proxies at once. False: another process has its name now.
        pub async fn set_node(&self, r: &Record, news: bool) -> Result<bool> {
            let all = self.group("");
            let (k, v) = (all.k("m/n/", r.name().as_bytes()), serde_json::to_vec(r)?);
            retry!(self, tr, {
                let known = tr.get(&k, false).await?.and_then(|v| serde_json::from_slice::<Record>(&v).ok());
                if known.as_ref().is_some_and(|o| o.joined > r.joined && !o.forgotten()) {
                    return Ok(false);
                }
                tr.set(&k, &v);
                if news || known.is_none_or(|o| o.joined != r.joined) {
                    tr.atomic_op(&all.k("m/v", b""), &1u64.to_le_bytes(), MutationType::Add);
                }
                Ok(true)
            })
        }
        /// Unless another process has taken its place.
        pub async fn remove_node(&self, r: &Record) -> Result<()> {
            let all = self.group("");
            let k = all.k("m/n/", r.name().as_bytes());
            retry!(self, tr, {
                let now = tr.get(&k, false).await?.and_then(|v| serde_json::from_slice::<Record>(&v).ok());
                if now.is_some_and(|n| n.joined == r.joined) {
                    tr.clear(&k);
                    tr.atomic_op(&all.k("m/v", b""), &1u64.to_le_bytes(), MutationType::Add);
                }
                Ok(())
            })
        }
        /// The cache nodes. The returned future resolves at the next change of the list.
        pub async fn follow_nodes(&self) -> Result<(Vec<Record>, Changed)> {
            let all = self.group("");
            retry!(self, tr, {
                let rows = self.range(&tr, all.k("m/n/", b""), all.k("m/n0", b""), 0).await?;
                let w = tr.watch(&all.k("m/v", b""));
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                Ok((rows.iter().filter_map(|(_, v)| serde_json::from_slice(v).ok()).collect(), w))
            })
        }
        /// Remove the results that older versions kept here.
        pub async fn forget_results(&self) -> Result<()> {
            retry!(self, tr, {
                for kind in ["e", "l", "x", "c"] {
                    tr.clear_range(&self.k(kind, b"/"), &self.k(kind, b"0"));
                }
                Ok(())
            })
        }

        fn hour(&self, kind: &str, hour: u32, name: &str) -> Vec<u8> {
            self.k(kind, &[&hour.to_be_bytes(), name.as_bytes()].concat())
        }
        pub async fn add_usage(&self, rows: &[(&(u32, String), &Used)]) -> Result<()> {
            retry!(self, tr, {
                for ((h, name), u) in rows {
                    // One long number: no field overflows into the next.
                    let sums: Vec<u8> = u.sums.iter().flat_map(|n| n.to_le_bytes()).collect();
                    tr.atomic_op(&self.hour("s/h/", *h, name), &sums, MutationType::Add);
                    for (kind, n) in [("s/m/s/", u.shared_bytes), ("s/m/c/", u.connections)] {
                        if n > 0 {
                            tr.atomic_op(&self.hour(kind, *h, name), &n.to_le_bytes(), MutationType::Max);
                        }
                    }
                }
                Ok(())
            })
        }
        pub async fn usage(&self, from: u32) -> Result<Hours> {
            let mut out = Hours::new();
            for kind in ["s/h/", "s/m/s/", "s/m/c/"] {
                let base = self.k(kind, b"").len();
                let (mut b, e) = (self.hour(kind, from, ""), self.hour(kind, u32::MAX, ""));
                // In parts, each within the time limit of a transaction.
                loop {
                    let rows = retry!(self, tr, self.range(&tr, b.clone(), e.clone(), 10_000).await)?;
                    for (k, v) in &rows {
                        let Some((h, name)) = k[base..].split_first_chunk::<4>() else { continue };
                        let n =
                            |i: usize| v.get(8 * i..8 * i + 8).map_or(0, |b| u64::from_le_bytes(b.try_into().unwrap()));
                        let u = out
                            .entry((u32::from_be_bytes(*h), String::from_utf8_lossy(name).into_owned()))
                            .or_default();
                        match kind {
                            "s/h/" => u.sums = std::array::from_fn(n),
                            "s/m/s/" => u.shared_bytes = n(0),
                            _ => u.connections = n(0),
                        }
                    }
                    if rows.len() < 10_000 {
                        break;
                    }
                    b = [&rows[rows.len() - 1].0[..], &[0]].concat();
                }
            }
            Ok(out)
        }
        /// Remove the hours before this one.
        pub async fn forget_usage(&self, before: u32) -> Result<()> {
            retry!(self, tr, {
                for kind in ["s/h/", "s/m/s/", "s/m/c/"] {
                    tr.clear_range(&self.k(kind, b""), &self.hour(kind, before, ""));
                }
                Ok(())
            })
        }

        /// Read all rules. The returned future resolves at the next change.
        pub async fn load(&self) -> Result<(Rules, Flushes, u64, Changed)> {
            let vkey = self.k("s/v", b"");
            retry!(self, tr, {
                let (r, f, v) = self.read(&tr, true).await?;
                let w = tr.watch(&vkey);
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                Ok((r, f, v, w))
            })
        }
        /// All of the rules, and their version. Without `snapshot`, the transaction fails if anybody changes one meanwhile.
        async fn read(&self, tr: &Transaction, snapshot: bool) -> R<(Rules, Flushes, u64)> {
            let (base, vkey) = (self.k("s/", b""), self.k("s/v", b""));
            let all = |a: &str, b: &str| self.range(tr, self.k(a, b""), self.k(b, b""), 0);
            let (rules, owners, stops, flushes, v) = tokio::try_join!(
                all("s/r/", "s/r0"),
                all("s/o/", "s/o0"),
                all("s/e/", "s/e0"),
                all("s/f/", "s/f0"),
                async { tr.get(&vkey, snapshot).await }
            )?;
            let (mut r, mut f) = (Rules::default(), Flushes::default());
            let name = |k: Vec<u8>| String::from_utf8_lossy(&k[base.len()..]).into_owned();
            for (k, v) in rules {
                let k = name(k);
                let ok = match k.split_at(4) {
                    ("r/u/", n) => known::<UserRule>(&v).map(|x| drop(r.users.insert(n.into(), x))),
                    ("r/t/", n) => known::<TableRule>(&v).map(|x| drop(r.tables.insert(n.into(), x))),
                    ("r/n/", n) => known::<Quota>(&v).map(|x| drop(r.user_quotas.insert(n.into(), x))),
                    ("r/g/", _) => known::<Quota>(&v).map(|x| r.quota = Some(x)),
                    (_, n) => known::<QueryRule>(&v).map(|x| drop(r.queries.insert(n.into(), x))),
                };
                if let Err(e) = ok {
                    tracing::error!("ignoring unreadable rule {k}: {e}");
                }
            }
            for (k, v) in owners {
                r.owners.insert(name(k)[2..].into(), String::from_utf8_lossy(&v).into_owned());
            }
            for (k, v) in stops {
                if let Ok(s) = known::<Stop>(&v) {
                    r.emergency.insert(name(k)[2..].into(), s);
                }
            }
            for (k, v) in flushes {
                let k = name(k);
                let at = u64::from_be_bytes(v[..].try_into().unwrap_or_default());
                match k.split_at(4.min(k.len())) {
                    ("f/t/", n) => drop(f.tables.insert(n.into(), at)),
                    ("f/q/", n) => drop(f.queries.insert(n.into(), at)),
                    _ => f.all = at,
                }
            }
            let v = v.map(|v| u64::from_le_bytes(v[..].try_into().unwrap_or_default())).unwrap_or(0);
            Ok((r, f, v))
        }

        pub async fn change(&self, changes: &[Change]) -> Result<()> {
            retry!(self, tr, self.write(&tr, changes).await)
        }
        /// Change rules depending on what they are now: nobody else changes them in between.
        pub async fn edit(&self, decide: &Decide<'_>) -> Result<Vec<Change>> {
            retry!(self, tr, {
                // It may have to begin again several times when others change rules, too.
                tr.set_option(O::Timeout(5_000))?;
                let (rules, _, version) = self.read(&tr, false).await?;
                match decide(&rules, version) {
                    Ok(c) if c.is_empty() => Ok(Ok(c)),
                    Ok(c) => self.write(&tr, &c).await.map(|_| Ok(c)),
                    Err(e) => Ok(Err(e)),
                }
            })?
        }
        async fn write(&self, tr: &Transaction, changes: &[Change]) -> R<()> {
            let now = now_ms();
            for c in changes {
                let (k, v) = match c {
                    Change::User(n, v) => (format!("r/u/{n}"), v.as_ref().map(serde_json::to_vec)),
                    Change::Table(n, v) => (format!("r/t/{n}"), v.as_ref().map(serde_json::to_vec)),
                    Change::Query(n, v) => (format!("r/q/{n}"), v.as_ref().map(serde_json::to_vec)),
                    Change::Quota(Some(n), v) => (format!("r/n/{n}"), v.as_ref().map(serde_json::to_vec)),
                    Change::Quota(None, v) => ("r/g/".into(), v.as_ref().map(serde_json::to_vec)),
                    Change::Owner(n, v) => (format!("o/{n}"), v.as_ref().map(|v| Ok(v.as_bytes().to_vec()))),
                    Change::Stop(n, v) => (format!("e/{n}"), v.as_ref().map(serde_json::to_vec)),
                    Change::FlushAll => ("f/a".into(), Some(Ok(now.to_be_bytes().to_vec()))),
                    Change::FlushTable(n) => (format!("f/t/{n}"), Some(Ok(now.to_be_bytes().to_vec()))),
                    Change::FlushQuery(n) => (format!("f/q/{n}"), Some(Ok(now.to_be_bytes().to_vec()))),
                };
                let k = self.k("s/", k.as_bytes());
                match v {
                    Some(Ok(v)) => tr.set(&k, &v),
                    Some(Err(e)) => tracing::error!("cannot encode a rule: {e}"),
                    None => tr.clear(&k),
                }
            }
            // Flush marks older than the longest TTL cannot matter any more.
            for (k, v) in self.range(tr, self.k("s/f/", b""), self.k("s/f0", b""), 200).await? {
                if u64::from_be_bytes(v[..].try_into().unwrap_or_default()) + MAX_TTL_MS < now {
                    tr.clear(&k);
                }
            }
            tr.atomic_op(&self.k("s/v", b""), &1u64.to_le_bytes(), MutationType::Add);
            Ok(())
        }

        /// The names of all server groups that have something here.
        pub async fn groups(&self) -> Result<Vec<String>> {
            let base = format!("{}/", self.root);
            retry!(self, tr, {
                let (mut all, mut from) = (vec![], base.clone().into_bytes());
                // '0' comes after '/'.
                let end = format!("{}0", self.root).into_bytes();
                while let Some((k, _)) = self.range(&tr, from, end.clone(), 1).await?.pop() {
                    let name = k[base.len()..].split(|b| *b == b'/').next().unwrap_or_default();
                    let name = String::from_utf8_lossy(name).into_owned();
                    from = format!("{base}{name}0").into_bytes();
                    if !name.is_empty() {
                        all.push(name);
                    }
                }
                Ok(all)
            })
        }

        /// The server that the proxies of the group have chosen for writes. The future resolves when that changes.
        pub async fn writer(&self) -> Result<(Option<Choice>, Changed)> {
            let key = self.k("w/", b"");
            retry!(self, tr, {
                let v = tr.get(&key, true).await?;
                let w = tr.watch(&key);
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                Ok((v.and_then(|v| serde_json::from_slice(&v).ok()), w))
            })
        }
        /// Choose this one instead of `old`. Returns what counts now: another proxy may have been faster, or there were too
        /// many changes lately.
        pub async fn choose_writer(&self, old: Option<&str>, id: &str, address: &str) -> Result<Option<Choice>> {
            let key = self.k("w/", b"");
            retry!(self, tr, {
                let now: Option<Choice> = tr.get(&key, false).await?.and_then(|v| serde_json::from_slice(&v).ok());
                if now.as_ref().map(|c| c.id.as_str()) != old {
                    return Ok(now);
                }
                let Some(new) = Choice::next(now.as_ref(), id, address, now_ms()) else { return Ok(now) };
                tr.set(&key, &serde_json::to_vec(&new).unwrap_or_default());
                Ok(Some(new))
            })
        }

        /// Remove everything of a server group, or of all of them and the cache nodes. Refused while it is in use. Returns whether
        /// there was anything.
        pub async fn purge(&self, group: Option<&str>) -> Result<bool> {
            let names = match group {
                Some(g) => vec![g.to_string()],
                None => self.groups().await?,
            };
            let r: Result<bool> = retry!(self, tr, {
                // Large clusters may take longer than a lookup.
                tr.set_option(O::Timeout(10_000))?;
                let seen = |v: &[u8]| serde_json::from_slice::<serde_json::Value>(v).ok()?["seen"].as_u64();
                let now = now_ms();
                for name in &names {
                    let of = self.group(name);
                    let (from, to) = (of.k("s/n/", b""), of.k("s/n0", b""));
                    let proxies = self.range(&tr, from.clone(), to.clone(), 0).await?;
                    // One that comes meanwhile.
                    tr.add_conflict_range(&from, &to, foundationdb::options::ConflictRangeType::Read)?;
                    if proxies.iter().any(|(_, v)| seen(v).is_some_and(|s| s + 30_000 > now)) {
                        return Ok(Err(anyhow::anyhow!(
                            "server group {name} is in use: a proxy serves it, or did so within the last 30 seconds"
                        )));
                    }
                }
                let (from, to) = match group {
                    Some(g) => (format!("{}/{g}/", self.root), format!("{}/{g}0", self.root)),
                    None => (format!("{}/", self.root), format!("{}0", self.root)),
                };
                if group.is_none() {
                    let (a, b) = (format!("{}//m/n/", self.root), format!("{}//m/n0", self.root));
                    let nodes = self.range(&tr, a.into_bytes(), b.into_bytes(), 0).await?;
                    let on = |v: &[u8]| seen(v).is_some_and(|s| s + 15_000 > now);
                    if nodes.iter().any(|(_, v)| on(v)) {
                        return Ok(Err(anyhow::anyhow!("a cache node runs, or did so within the last 15 seconds")));
                    }
                }
                let any = !self.range(&tr, from.clone().into_bytes(), to.clone().into_bytes(), 1).await?.is_empty();
                tr.clear_range(from.as_bytes(), to.as_bytes());
                if let (Some(g), true) = (group, any) {
                    // Cache nodes may still have results: a new group with this name must not get them.
                    tr.set(&self.group(g).k("s/", b"f/a"), &now.to_be_bytes());
                }
                Ok(Ok(any))
            })?;
            r
        }

        /// Become, or stay, the one who reads the binary log.
        pub async fn lead(&self) -> Result<bool> {
            let k = self.k("s/i/lead", b"");
            retry!(self, tr, {
                let held = tr.get(&k, false).await?;
                let other = held.as_deref().is_some_and(|v| {
                    v.len() == 16
                        && v[..8] != self.node.to_be_bytes()
                        && u64::from_be_bytes(v[8..].try_into().unwrap()) > now_ms()
                });
                if !other {
                    tr.set(&k, &self.lease_value());
                }
                Ok(!other)
            })
        }
        /// Let another proxy read the log at once.
        pub async fn resign(&self) -> Result<()> {
            let k = self.k("s/i/lead", b"");
            retry!(self, tr, {
                let held = tr.get(&k, false).await?;
                if held.is_some_and(|v| v[..8.min(v.len())] == self.node.to_be_bytes()) {
                    tr.clear(&k);
                }
                Ok(())
            })
        }
        /// Up to where the binary log has been read, as stored by `announce`.
        pub async fn reader_place(&self) -> Result<Option<Vec<u8>>> {
            let k = self.k("s/i/p", b"");
            retry!(self, tr, Ok(tr.get(&k, false).await?.map(|v| v.to_vec())))
        }
        /// A batch of changes: these tables, or `*` for everything. False if another proxy reads the log now.
        ///
        /// Keys: `s/i/v` number of the last batch, `s/i/l/<number>` its tables, `s/i/t/<table>` number of the last
        /// change, `s/i/u/<user>` the same for a user who lost privileges, and when, `s/i/p` position in the binary log, `s/i/b` sign of life.
        pub async fn announce(&self, tables: &[String], place: Option<&[u8]>, beat: &[u8]) -> Result<bool> {
            let lead = self.k("s/i/lead", b"");
            let list = postcard::to_stdvec(tables)?;
            retry!(self, tr, {
                if !tr.get(&lead, false).await?.is_some_and(|v| v[..8.min(v.len())] == self.node.to_be_bytes()) {
                    return Ok(false);
                }
                if !tables.is_empty() {
                    self.mark(&tr, tables, &list).await?;
                }
                if let Some(p) = place {
                    tr.set(&self.k("s/i/p", b""), p);
                }
                tr.set(&self.k("s/i/b", b""), beat);
                Ok(true)
            })
        }
        /// Tables that clients of this proxy have written to. For groups where nobody reads the log.
        pub async fn announce_writes(&self, tables: &[String]) -> Result<()> {
            let list = postcard::to_stdvec(tables)?;
            retry!(self, tr, self.mark(&tr, tables, &list).await)
        }
        /// The next number, for a batch of changes.
        async fn mark(&self, tr: &Transaction, tables: &[String], list: &[u8]) -> R<()> {
            let vkey = self.k("s/i/v", b"");
            // Never a number that was used before, even if all keys have been removed.
            let seq = tr.get(&vkey, false).await?.map_or(now_ms(), |v| number(&v)) + 1;
            if tables.iter().any(|t| t == crate::invalidate::ALL) {
                tr.clear_range(&self.k("s/i/t/", b""), &self.k("s/i/t0", b""));
                tr.clear_range(&self.k("s/i/u/", b""), &self.k("s/i/u0", b""));
            }
            let now = now_ms();
            let mut users = false;
            for t in tables {
                if let Some(u) = t.strip_prefix(USER) {
                    users = true;
                    let v = [seq.to_be_bytes(), now.to_be_bytes()].concat();
                    tr.set(&self.k("s/i/u/", u.as_bytes()), &v);
                } else {
                    tr.set(&self.k("s/i/t/", t.as_bytes()), &seq.to_be_bytes());
                }
            }
            // Many accounts exist for an hour only.
            if users && seq.is_multiple_of(16) {
                for (k, v) in self.range(tr, self.k("s/i/u/", b""), self.k("s/i/u0", b""), 0).await? {
                    if v.get(8..).map_or(0, number) + MAX_TTL_MS < now {
                        tr.clear(&k);
                    }
                }
            }
            tr.set(&self.k("s/i/l/", &seq.to_be_bytes()), list);
            let old = (seq - LOG.min(seq)).to_be_bytes();
            tr.clear_range(&self.k("s/i/l/", b""), &self.k("s/i/l/", &old));
            tr.set(&vkey, &seq.to_be_bytes());
            Ok(())
        }
        /// The changes after this number. The returned future resolves when there are more.
        pub async fn follow(&self, since: u64) -> Result<(News, Changed)> {
            let (vkey, bkey) = (self.k("s/i/v", b""), self.k("s/i/b", b""));
            retry!(self, tr, {
                let (seq, beat) =
                    tokio::try_join!(async { tr.get(&vkey, true).await }, async { tr.get(&bkey, true).await })?;
                let seq = seq.map_or(0, |v| number(&v));
                let after = |n: u64| self.k("s/i/l/", &n.to_be_bytes());
                let mut marks = vec![];
                if since > 0 && since < seq && seq - since < LOG {
                    let rows = self.range(&tr, after(since + 1), after(seq + 1), 0).await?;
                    let one = |(k, v): &(Vec<u8>, Vec<u8>)| (number(&k[k.len() - 8..]), postcard::from_bytes(v).ok());
                    marks = rows.iter().map(one).filter_map(|(n, t)| Some((n, t?))).collect();
                }
                // Too far behind for the list of batches.
                if since != seq && marks.len() as u64 != seq.wrapping_sub(since) {
                    let base = self.k("s/i/t/", b"");
                    let rows = self.range(&tr, base.clone(), self.k("s/i/t0", b""), 0).await?;
                    let name = |k: &[u8]| String::from_utf8_lossy(&k[base.len()..]).into_owned();
                    marks = rows.iter().map(|(k, v)| (number(v), vec![name(k)])).collect();
                    let users = self.range(&tr, self.k("s/i/u/", b""), self.k("s/i/u0", b""), 0).await?;
                    let one = |(k, v): &(Vec<u8>, Vec<u8>)| {
                        (number(&v[..8.min(v.len())]), vec![format!("{USER}{}", name(k))])
                    };
                    marks.extend(users.iter().map(one));
                }
                let w = tr.watch(&vkey);
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
                    }
                });
                Ok((News { seq, marks, beat: beat.map(|b| b.to_vec()) }, w))
            })
        }

        /// An empty row removes that pattern.
        pub async fn publish(&self, node: &str, info: Vec<u8>, stats: Vec<(String, Vec<u8>)>) -> Result<()> {
            retry!(self, tr, {
                tr.set(&self.k("s/n/", node.as_bytes()), &info);
                for (id, row) in &stats {
                    let k = self.k("s/q/", format!("{node}/{id}").as_bytes());
                    if row.is_empty() { tr.clear(&k) } else { tr.set(&k, row) }
                }
                Ok(())
            })
        }
        async fn values(&self, kind: &str) -> Result<Vec<Vec<u8>>> {
            let (b, e) = (self.k(&format!("{kind}/"), b""), self.k(&format!("{kind}0"), b""));
            retry!(self, tr, Ok(self.range(&tr, b.clone(), e.clone(), 0).await?.into_iter().map(|x| x.1).collect()))
        }
        pub async fn nodes(&self) -> Result<Vec<Vec<u8>>> {
            self.values("s/n").await
        }
        pub async fn node_stats(&self) -> Result<Vec<Vec<u8>>> {
            self.values("s/q").await
        }
        pub async fn forget_node(&self, node: &str) -> Result<()> {
            retry!(self, tr, {
                tr.clear(&self.k("s/n/", node.as_bytes()));
                tr.clear(&self.k("s/t/", node.as_bytes()));
                tr.clear_range(
                    &self.k("s/q/", format!("{node}/").as_bytes()),
                    &self.k("s/q/", format!("{node}0").as_bytes()),
                );
                Ok(())
            })
        }
    }

    /// So many batches of changes are kept.
    const LOG: u64 = 5_000;
    fn number(v: &[u8]) -> u64 {
        v.try_into().map_or(0, u64::from_be_bytes)
    }
}
