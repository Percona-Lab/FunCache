//! FoundationDB: the shared cache tier and the shared state (rules, flushes, node list, statistics).
//!
//! Layout below `<prefix>/`:
//!   e/<key16><chunk u16>   cached response; chunk 0 starts with a header
//!   l/<key16>              lease: who is running this query at the moment
//!   x/<bucket u64><key16>  expiry index, swept in the background
//!   s/r/{u,t,q}/<name>     rules        s/f/{a,t/..,q/..}  flush times
//!   s/v                    version, watched by all proxies
//!   s/u/{g,u/<user>}       saved request units     s/t/<node>  its connections by user
//!   s/h/<hour><user>       usage: sums; s/m/{s,c}/<hour><user>: highest shared size and connections
//!   s/i/...                changes in the database, see `follow` and `announce`
//!   s/n/<node>             proxies      s/q/<node>/<digest> their statistics

use super::{Key, Stored};
use crate::invalidate::News;
use crate::limiter::{Rate, Savings};
use crate::pack::Shrink;
use crate::policy::{Change, Flushes, Rules};
use crate::usage::{Hours, Used};
use anyhow::Result;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;

pub type Changed = Pin<Box<dyn Future<Output = ()> + Send>>;

#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
pub enum Got {
    Hit(Stored),
    /// Nobody has the result; the caller now holds the lease to produce it.
    Lease,
    /// Another proxy is running the query. The future resolves when something changed.
    Wait(Changed),
}

#[cfg_attr(not(feature = "fdb"), allow(dead_code))]
pub enum Look {
    Hit(Stored),
    /// No result. Is another proxy producing it?
    Missing {
        held: bool,
    },
}

#[cfg(not(feature = "fdb"))]
pub use stub::Fdb;
#[cfg(not(feature = "fdb"))]
mod stub {
    use super::*;
    /// Built without FoundationDB: no value of this type exists.
    pub enum Fdb {}
    impl Fdb {
        pub fn open(_: &str, _: &str, _: u64, _: u64, _: std::time::Duration) -> Result<Self> {
            anyhow::bail!("this binary was built without FoundationDB support")
        }
        pub async fn look(&self, _: Key, _: bool, _: bool, _: impl Fn(&Stored) -> bool) -> Result<Look> {
            match *self {}
        }
        pub async fn acquire(&self, _: Key, _: impl Fn(&Stored) -> bool) -> Result<Got> {
            match *self {}
        }
        pub async fn take(&self, _: Key) -> Result<bool> {
            match *self {}
        }
        pub async fn renew(&self, _: Key) -> Result<()> {
            match *self {}
        }
        pub async fn release(&self, _: Key) -> Result<()> {
            match *self {}
        }
        pub async fn put(&self, _: Key, _: &Stored, _: &str, _: &Shrink) -> Result<Option<u64>> {
            match *self {}
        }
        pub async fn size(&self) -> Result<u64> {
            match *self {}
        }
        pub fn group(&self, _: &str) -> Self {
            match *self {}
        }
        pub async fn size_of_all(&self) -> Result<u64> {
            match *self {}
        }
        pub async fn sweep(&self) -> Result<usize> {
            match *self {}
        }
        pub async fn tenant_sizes(&self) -> Result<std::collections::HashMap<String, u64>> {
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
        pub async fn forget_usage(&self, _: u32) -> Result<()> {
            match *self {}
        }
        pub async fn change(&self, _: &[Change]) -> Result<()> {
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
        pub async fn reader_place(&self) -> Result<Option<Vec<u8>>> {
            match *self {}
        }
        pub async fn announce(&self, _: &[String], _: Option<&[u8]>, _: &[u8]) -> Result<bool> {
            match *self {}
        }
        pub async fn follow(&self, _: u64) -> Result<(News, Changed)> {
            match *self {}
        }
    }
}

#[cfg(feature = "fdb")]
pub use real::Fdb;
#[cfg(feature = "fdb")]
mod real {
    use super::*;
    use crate::config::Quota;
    use crate::invalidate::USER;
    use crate::policy::{MAX_TTL_MS, QueryRule, TableRule, UserRule};
    use crate::stats::now_ms;
    use anyhow::Context;
    use bytes::Bytes;
    use foundationdb::options::{MutationType, TransactionOption as O};
    use foundationdb::{Database, FdbError, RangeOption, Transaction};
    use futures_util::TryStreamExt;
    use parking_lot::Mutex;
    use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
    use std::sync::{Arc, OnceLock};
    use std::time::{Duration, Instant};

    const CHUNK: usize = 90_000;
    const LEASE_MS: u64 = 3_000;
    const BUCKET_MS: u64 = 5_000;

    /// The latest version of the database that is known, for reads that may miss the last moment. Asking for one takes
    /// as long as the read itself.
    #[derive(Default)]
    struct Recent {
        /// When it was asked for, and the version.
        last: Mutex<Option<(Instant, i64)>>,
        asking: AtomicBool,
    }

    pub struct Fdb {
        db: Arc<Database>,
        recent: Arc<Recent>,
        /// Use `recent` for this long.
        read_age: Duration,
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

    impl Recent {
        fn learn(&self, asked: Instant, version: i64) {
            let mut l = self.last.lock();
            if l.is_none_or(|l| l.0 < asked) {
                *l = Some((asked, version));
            }
        }
    }

    impl Fdb {
        pub fn open(cluster_file: &str, prefix: &str, node: u64, timeout_ms: u64, read_age: Duration) -> Result<Self> {
            NETWORK.get_or_init(|| {
                // Called once per process. The network thread runs until the process exits, so the
                // guard is deliberately leaked; no transaction can outlive it.
                std::mem::forget(foundationdb::boot());
            });
            anyhow::ensure!(std::path::Path::new(cluster_file).exists(), "no cluster file at {cluster_file}");
            let db = Database::from_path(cluster_file).with_context(|| format!("opening {cluster_file}"))?;
            Ok(Fdb {
                db: Arc::new(db),
                recent: Default::default(),
                read_age,
                root: prefix.into(),
                prefix: prefix.into(),
                node,
                timeout_ms: timeout_ms as i64,
            })
        }

        /// The part of one server group.
        pub fn group(&self, name: &str) -> Self {
            Fdb {
                db: self.db.clone(),
                recent: self.recent.clone(),
                prefix: format!("{}/{name}", self.root),
                root: self.root.clone(),
                ..*self
            }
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
        fn chunk(&self, key: Key, n: u16) -> Vec<u8> {
            let mut r = key.to_be_bytes().to_vec();
            r.extend_from_slice(&n.to_be_bytes());
            self.k("e/", &r)
        }
        fn entry_range(&self, key: Key) -> (Vec<u8>, Vec<u8>) {
            (self.chunk(key, 0), self.chunk(key, u16::MAX))
        }
        fn lease(&self, key: Key) -> Vec<u8> {
            self.k("l/", &key.to_be_bytes())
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

        /// Does another proxy hold this lease?
        fn held(&self, v: Option<&[u8]>) -> bool {
            v.is_some_and(|v| {
                v.len() == 16
                    && v[..8] != self.node.to_be_bytes()
                    && u64::from_be_bytes(v[8..].try_into().unwrap()) > now_ms()
            })
        }

        /// Read a version that is at most `read_age` old. Before it gets too old, the next one is fetched in the background.
        async fn read_recent(&self, tr: &Transaction) -> R<()> {
            let r = &self.recent;
            let last = r.last.lock().filter(|l| l.0.elapsed() < self.read_age);
            let Some((at, version)) = last else {
                let start = Instant::now();
                let v = tr.get_read_version().await?;
                r.learn(start, v);
                return Ok(());
            };
            tr.set_read_version(version);
            if at.elapsed() > self.read_age / 2 && !r.asking.swap(true, Relaxed) {
                let next = self.trx().inspect_err(|_| r.asking.store(false, Relaxed))?;
                let r = r.clone();
                tokio::spawn(async move {
                    let start = Instant::now();
                    if let (Ok(()), Ok(v)) = (next.set_option(O::CausalReadRisky), next.get_read_version().await) {
                        r.learn(start, v);
                    }
                    r.asking.store(false, Relaxed);
                });
            }
            Ok(())
        }

        /// Fetch the result with as little work as possible: most results fit into one value, and the lease does not
        /// matter if there is one. May overlook a result stored in the last moment.
        /// `likely` there: then read the lease only afterwards, if needed. `recent`: may miss the last moment, but takes only one
        /// round trip.
        pub async fn look(&self, key: Key, likely: bool, recent: bool, good: impl Fn(&Stored) -> bool) -> Result<Look> {
            let tr = self.trx()?;
            tr.set_option(O::CausalReadRisky)?;
            if recent && !self.read_age.is_zero() {
                self.read_recent(&tr).await?;
            }
            let (chunk, lease) = (self.chunk(key, 0), self.lease(key));
            let (first, held) = if likely {
                (tr.get(&chunk, true).await?, None)
            } else {
                let (a, b) = tokio::try_join!(tr.get(&chunk, true), tr.get(&lease, true))?;
                (a, Some(b))
            };
            if let Some(s) = self.whole(&tr, key, first.as_deref()).await?.filter(|s| s.expires > now_ms() && good(s)) {
                return Ok(Look::Hit(s));
            }
            let held = match held {
                Some(h) => h,
                None => tr.get(&lease, true).await?,
            };
            Ok(Look::Missing { held: self.held(held.as_deref()) })
        }
        async fn whole(&self, tr: &Transaction, key: Key, first: Option<&[u8]>) -> R<Option<Stored>> {
            let Some(first) = first else { return Ok(None) };
            let mut rows = vec![];
            if first.len() == CHUNK {
                rows = self.range(tr, self.chunk(key, 1), self.chunk(key, u16::MAX), 0).await?;
            }
            let all = std::iter::once(first.to_vec()).chain(rows.into_iter().map(|r| r.1));
            Ok(decode(all))
        }

        /// Take the lease for a query that is running already. False: another proxy runs it as well.
        pub async fn take(&self, key: Key) -> Result<bool> {
            let lease = self.lease(key);
            retry!(self, tr, {
                tr.set_option(O::CausalReadRisky)?;
                let free = !self.held(tr.get(&lease, false).await?.as_deref());
                if free {
                    tr.set(&lease, &self.lease_value());
                }
                Ok(free)
            })
        }

        /// Fetch the result, or become the one who produces it. Results that are not `good` are ignored.
        pub async fn acquire(&self, key: Key, good: impl Fn(&Stored) -> bool) -> Result<Got> {
            let lease = self.lease(key);
            enum Step {
                Hit(Stored),
                Taken,
                Wait(Changed),
            }
            let step = retry!(self, tr, {
                tr.set_option(O::CausalReadRisky)?;
                let (b, e) = self.entry_range(key);
                // The lease is read with conflict checking, so only one proxy can take it.
                let (rows, held) = tokio::try_join!(self.range(&tr, b, e, 0), async { tr.get(&lease, false).await })?;
                let now = now_ms();
                match decode(rows.into_iter().map(|r| r.1)).filter(|s| s.expires > now && good(s)) {
                    Some(s) => Ok(Step::Hit(s)),
                    None => {
                        if self.held(held.as_deref()) {
                            let w = tr.watch(&lease);
                            Ok(Step::Wait(Box::pin(async move {
                                if w.await.is_err() {
                                    // Do not let a failing watch turn the caller's loop into a busy loop.
                                    tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                                }
                            })))
                        } else {
                            tr.set(&lease, &self.lease_value());
                            Ok(Step::Taken)
                        }
                    }
                }
            })?;
            Ok(match step {
                Step::Hit(s) => Got::Hit(s),
                Step::Taken => Got::Lease,
                Step::Wait(w) => Got::Wait(w),
            })
        }

        /// Only if it is still ours: after a pause of this process another proxy may have taken over.
        pub async fn renew(&self, key: Key) -> Result<()> {
            let l = self.lease(key);
            retry!(self, tr, {
                if tr.get(&l, false).await?.is_some_and(|v| v[..8.min(v.len())] == self.node.to_be_bytes()) {
                    tr.set(&l, &self.lease_value());
                }
                Ok(())
            })
        }

        /// Give up the lease without a result, so another proxy can try at once.
        pub async fn release(&self, key: Key) -> Result<()> {
            let l = self.lease(key);
            retry!(self, tr, {
                if tr.get(&l, false).await?.is_some_and(|v| v[..8.min(v.len())] == self.node.to_be_bytes()) {
                    tr.clear(&l);
                }
                Ok(())
            })
        }

        /// The index entry of a result, by expiry. Its value says how much space it takes, and whose.
        fn due(&self, key: Key, expires: u64) -> Vec<u8> {
            let mut x = (expires / BUCKET_MS + 1).to_be_bytes().to_vec();
            x.extend_from_slice(&key.to_be_bytes());
            self.k("x/", &x)
        }
        /// Keep the sum for the owner of a result, in the same transaction that adds or removes it.
        fn account(&self, tr: &Transaction, owner: &[u8], add: bool) {
            let Some((size, name)) = owner.split_first_chunk::<4>() else { return };
            let size = u32::from_le_bytes(*size) as i64;
            let k = self.k("c/", name);
            tr.atomic_op(&k, &(if add { size } else { -size }).to_le_bytes(), MutationType::Add);
            tr.atomic_op(&k, &0i64.to_le_bytes(), MutationType::CompareAndClear);
        }
        /// Bytes of the results of each user.
        pub async fn tenant_sizes(&self) -> Result<std::collections::HashMap<String, u64>> {
            let tr = self.trx()?;
            let base = self.k("c/", b"");
            let rows = self.range(&tr, base.clone(), self.k("c0", b""), 0).await?;
            let size = |v: &[u8]| v.try_into().map_or(0, i64::from_le_bytes).max(0) as u64;
            Ok(rows.iter().map(|(k, v)| (String::from_utf8_lossy(&k[base.len()..]).into_owned(), size(v))).collect())
        }

        /// Store a result and release the lease in one step. Returns its size there, None if a newer result is there already, which happens
        /// if this process stood still for so long that another proxy took over.
        /// `tenant`: whose space it takes.
        pub async fn put(&self, key: Key, s: &Stored, tenant: &str, shrink: &Shrink) -> Result<Option<u64>> {
            let head = postcard::to_stdvec(s)?;
            // Space there and the way to it cost more than in the local cache: any saving is worth it, but not the attempt
            // if the results of this query never get smaller.
            let small = s.wire.len() < 1000;
            let body =
                if small || shrink.promising(0.05, 50) { lz4_flex::compress_prepend_size(&s.wire) } else { vec![] };
            if !small && !body.is_empty() {
                shrink.learn(s.wire.len(), body.len());
            }
            let lz = !body.is_empty() && body.len() < s.wire.len();
            let mut v = Vec::with_capacity(head.len() + body.len() + 5);
            v.push(3 + lz as u8);
            v.extend_from_slice(&(head.len() as u16).to_be_bytes());
            v.extend_from_slice(&head);
            v.extend_from_slice(if lz { &body } else { &s.wire });
            anyhow::ensure!(v.len() < 9 << 20, "result too large for one transaction");
            let x = self.due(key, s.expires);
            let owner = [&(v.len() as u32).to_le_bytes(), tenant.as_bytes()].concat();
            let first = self.chunk(key, 0);
            retry!(self, tr, {
                let old = tr.get(&first, false).await?;
                if let Some((o, ..)) = old.and_then(|v| header(&v)) {
                    if o.created > s.created && o.expires > now_ms() {
                        return Ok(None);
                    }
                    let due = self.due(key, o.expires);
                    if let Some(owner) = tr.get(&due, false).await? {
                        self.account(&tr, &owner, false);
                        tr.clear(&due);
                    }
                }
                let (b, e) = self.entry_range(key);
                tr.clear_range(&b, &e);
                for (i, c) in v.chunks(CHUNK).enumerate() {
                    tr.set(&self.chunk(key, i as u16), c);
                }
                tr.set(&x, &owner);
                self.account(&tr, &owner, true);
                tr.clear(&self.lease(key));
                Ok(Some(v.len() as u64))
            })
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

        /// Approximate bytes used by cached results.
        pub async fn size(&self) -> Result<u64> {
            let tr = self.trx()?;
            Ok(tr.get_estimated_range_size_bytes(&self.k("e/", b""), &self.k("e0", b"")).await? as u64)
        }

        /// The same for all server groups together, with rules and statistics.
        pub async fn size_of_all(&self) -> Result<u64> {
            let tr = self.trx()?;
            let (b, e) = (format!("{}/", self.root), format!("{}0", self.root));
            Ok(tr.get_estimated_range_size_bytes(b.as_bytes(), e.as_bytes()).await? as u64)
        }

        /// Remove expired results. Returns the number of index entries handled.
        pub async fn sweep(&self) -> Result<usize> {
            let now = now_ms();
            let (b, e) = (self.k("x/", b""), self.k("x/", &(now / BUCKET_MS).to_be_bytes()));
            retry!(self, tr, {
                let due = self.range(&tr, b.clone(), e.clone(), 500).await?;
                let keys: Vec<Key> =
                    due.iter().map(|(k, _)| Key::from_be_bytes(k[k.len() - 16..].try_into().unwrap())).collect();
                let names: Vec<_> = keys.iter().map(|k| self.chunk(*k, 0)).collect();
                // Read with conflict checking: a result stored meanwhile must not be removed.
                let heads = futures_util::future::try_join_all(names.iter().map(|n| tr.get(n, false))).await?;
                for (key, head) in keys.iter().zip(heads) {
                    if head.is_some_and(|h| header(&h).is_none_or(|(s, _, _)| s.expires <= now)) {
                        let (b, e) = self.entry_range(*key);
                        tr.clear_range(&b, &e);
                    }
                }
                for (k, owner) in &due {
                    self.account(&tr, owner, false);
                    tr.clear(k);
                }
                Ok(due.len())
            })
        }

        /// Read all rules. The returned future resolves at the next change.
        pub async fn load(&self) -> Result<(Rules, Flushes, u64, Changed)> {
            let vkey = self.k("s/v", b"");
            retry!(self, tr, {
                let base = self.k("s/", b"");
                let (rules, flushes, v) = tokio::try_join!(
                    self.range(&tr, self.k("s/r/", b""), self.k("s/r0", b""), 0),
                    self.range(&tr, self.k("s/f/", b""), self.k("s/f0", b""), 0),
                    async { tr.get(&vkey, true).await }
                )?;
                let (mut r, mut f) = (Rules::default(), Flushes::default());
                for (k, v) in rules {
                    let k = String::from_utf8_lossy(&k[base.len()..]).into_owned();
                    let ok = match k.split_at(4) {
                        ("r/u/", n) => {
                            serde_json::from_slice::<UserRule>(&v).map(|x| drop(r.users.insert(n.into(), x)))
                        }
                        ("r/t/", n) => {
                            serde_json::from_slice::<TableRule>(&v).map(|x| drop(r.tables.insert(n.into(), x)))
                        }
                        ("r/n/", n) => {
                            serde_json::from_slice::<Quota>(&v).map(|x| drop(r.user_quotas.insert(n.into(), x)))
                        }
                        ("r/g/", _) => serde_json::from_slice::<Quota>(&v).map(|x| r.quota = Some(x)),
                        (_, n) => serde_json::from_slice::<QueryRule>(&v).map(|x| drop(r.queries.insert(n.into(), x))),
                    };
                    if let Err(e) = ok {
                        tracing::error!("ignoring unreadable rule {k}: {e}");
                    }
                }
                for (k, v) in flushes {
                    let k = String::from_utf8_lossy(&k[base.len()..]).into_owned();
                    let at = u64::from_be_bytes(v[..].try_into().unwrap_or_default());
                    match k.split_at(4.min(k.len())) {
                        ("f/t/", n) => drop(f.tables.insert(n.into(), at)),
                        ("f/q/", n) => drop(f.queries.insert(n.into(), at)),
                        _ => f.all = at,
                    }
                }
                let v = v.map(|v| u64::from_le_bytes(v[..].try_into().unwrap_or_default())).unwrap_or(0);
                let w = tr.watch(&vkey);
                let w: Changed = Box::pin(async move {
                    if w.await.is_err() {
                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                    }
                });
                Ok((r, f, v, w))
            })
        }

        pub async fn change(&self, changes: &[Change]) -> Result<()> {
            let now = now_ms();
            retry!(self, tr, {
                for c in changes {
                    let (k, v) = match c {
                        Change::User(n, v) => (format!("r/u/{n}"), v.as_ref().map(serde_json::to_vec)),
                        Change::Table(n, v) => (format!("r/t/{n}"), v.as_ref().map(serde_json::to_vec)),
                        Change::Query(n, v) => (format!("r/q/{n}"), v.as_ref().map(serde_json::to_vec)),
                        Change::Quota(Some(n), v) => (format!("r/n/{n}"), v.as_ref().map(serde_json::to_vec)),
                        Change::Quota(None, v) => ("r/g/".into(), v.as_ref().map(serde_json::to_vec)),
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
                for (k, v) in self.range(&tr, self.k("s/f/", b""), self.k("s/f0", b""), 200).await? {
                    if u64::from_be_bytes(v[..].try_into().unwrap_or_default()) + MAX_TTL_MS < now {
                        tr.clear(&k);
                    }
                }
                tr.atomic_op(&self.k("s/v", b""), &1u64.to_le_bytes(), MutationType::Add);
                Ok(())
            })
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
            let (vkey, lead) = (self.k("s/i/v", b""), self.k("s/i/lead", b""));
            let list = postcard::to_stdvec(tables)?;
            retry!(self, tr, {
                if !tr.get(&lead, false).await?.is_some_and(|v| v[..8.min(v.len())] == self.node.to_be_bytes()) {
                    return Ok(false);
                }
                if !tables.is_empty() {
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
                        for (k, v) in self.range(&tr, self.k("s/i/u/", b""), self.k("s/i/u0", b""), 0).await? {
                            if v.get(8..).map_or(0, number) + MAX_TTL_MS < now {
                                tr.clear(&k);
                            }
                        }
                    }
                    tr.set(&self.k("s/i/l/", &seq.to_be_bytes()), &list);
                    let old = (seq - LOG.min(seq)).to_be_bytes();
                    tr.clear_range(&self.k("s/i/l/", b""), &self.k("s/i/l/", &old));
                    tr.set(&vkey, &seq.to_be_bytes());
                }
                if let Some(p) = place {
                    tr.set(&self.k("s/i/p", b""), p);
                }
                tr.set(&self.k("s/i/b", b""), beat);
                Ok(true)
            })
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

        pub async fn publish(&self, node: &str, info: Vec<u8>, stats: Vec<(String, Vec<u8>)>) -> Result<()> {
            retry!(self, tr, {
                tr.set(&self.k("s/n/", node.as_bytes()), &info);
                for (id, row) in &stats {
                    tr.set(&self.k("s/q/", format!("{node}/{id}").as_bytes()), row);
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

    /// (header, compressed, offset of the body)
    fn header(v: &[u8]) -> Option<(Stored, bool, usize)> {
        let lz = match v.first()? {
            // 1 and 2 were used by versions without `Stored::pos`.
            3 => false,
            4 => true,
            _ => return None,
        };
        let n = u16::from_be_bytes([*v.get(1)?, *v.get(2)?]) as usize;
        Some((postcard::from_bytes(v.get(3..3 + n)?).ok()?, lz, 3 + n))
    }

    fn decode(mut it: impl Iterator<Item = Vec<u8>>) -> Option<Stored> {
        let mut v = it.next()?;
        it.for_each(|c| v.extend_from_slice(&c));
        let (mut s, lz, at) = header(&v)?;
        s.wire =
            if lz { lz4_flex::decompress_size_prepended(&v[at..]).ok()?.into() } else { Bytes::from(v).slice(at..) };
        s.status_at.iter().all(|&a| a as usize + 2 <= s.wire.len()).then_some(s)
    }
}
