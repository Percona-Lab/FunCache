//! Compression of results in the local cache with LZ4 or zstd, where it is worth it. What a query pattern gave before says whether
//! to try. A result that is used often is kept as it is, since each use would have to decompress it.

use crate::app::App;
use crate::cache::Entry;
use crate::config::{self, Compress, PackMethod};
use crate::sharing::Avg;
use crate::stats::{add, inc, now_ms};
use std::cell::RefCell;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering::Relaxed};
use std::time::Instant;

/// Zstandard's own mark. As the length in front of LZ4 data it would be 4 GB, more than any result has.
const ZSTD: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];

thread_local! {
    // Making these is slow.
    static PACK: RefCell<Option<zstd::bulk::Compressor<'static>>> = const { RefCell::new(None) };
    static UNPACK: RefCell<Option<zstd::bulk::Decompressor<'static>>> = const { RefCell::new(None) };
}

/// How well the results of a pattern compress.
#[derive(Default)]
pub struct Shrink {
    /// Size after compression, as part of the size before.
    pub to: Avg,
    not_tried: AtomicU32,
}

impl Shrink {
    pub fn learn(&self, before: usize, after: usize) {
        self.to.add(after as f64 / before.max(1) as f64, 8.0);
    }
    /// Data changes, so one of `retry` results is compressed even if it did not help before.
    pub fn promising(&self, min_saving: f64, retry: u32) -> bool {
        self.to.get().is_none_or(|to| to <= 1.0 - min_saving)
            || self.not_tried.fetch_add(1, Relaxed) % retry.max(1) == retry.max(1) - 1
    }
}

/// The compressed form if it saves enough.
fn pack(s: &Shrink, wire: &[u8], c: &config::Cache) -> Option<Vec<u8>> {
    if !s.promising(c.compress_min_saving, c.compress_retry) {
        return None;
    }
    let p = match c.compress_method {
        PackMethod::Lz4 => lz4_flex::compress_prepend_size(wire),
        PackMethod::Zstd => PACK.with_borrow_mut(|z| {
            if z.is_none() {
                *z = zstd::bulk::Compressor::new(c.compress_level).ok();
            }
            z.as_mut()?.compress(wire).ok()
        })?,
    };
    s.learn(wire.len(), p.len());
    (p.len() as f64 <= wire.len() as f64 * (1.0 - c.compress_min_saving)).then_some(p)
}

/// `len`: the length before compression.
pub fn unpack(b: &[u8], len: usize) -> Vec<u8> {
    if b.starts_with(&ZSTD) {
        return UNPACK.with_borrow_mut(|z| {
            let z = z.get_or_insert_with(|| zstd::bulk::Decompressor::new().expect("memory for zstd"));
            z.decompress(b, len).expect("compressed by this process")
        });
    }
    lz4_flex::decompress_size_prepended(b).expect("compressed by this process")
}

/// The form in which a result goes into the local cache.
pub fn for_local(app: &App, e: &Arc<Entry>) -> Arc<Entry> {
    let c = &app.cfg.cache;
    if c.compress == Compress::Off
        || e.packed()
        || e.len() < c.compress_min_size.0 as usize
        || e.len() > u32::MAX as usize
    {
        return e.clone();
    }
    if c.compress == Compress::Auto {
        let short = app.local().tight.load(Relaxed) || e.spec.ctx.tenant.tight(c.compress_when_full);
        let hot = || app.local().peek(&e.key).is_some_and(|old| old.used_often(c.compress_max_hits));
        if !short || hot() {
            return e.clone();
        }
    }
    let start = Instant::now();
    let p = pack(&e.spec.digest.shrink, &e.plain(), c);
    add(&e.spec.ctx.stats.mine().pack_us, start.elapsed().as_micros() as u64);
    p.map_or_else(|| e.clone(), |p| e.with(&p, e.len() as u32))
}

/// A compressed result that turns out to be used often is put back uncompressed.
pub fn used(app: &App, e: Arc<Entry>) -> Arc<Entry> {
    let c = &app.cfg.cache;
    if !e.packed() || c.compress != Compress::Auto || !e.used_often(c.compress_max_hits) || e.s.expires <= now_ms() {
        return e;
    }
    let new = e.with(&e.plain(), 0);
    inc(&e.spec.ctx.stats.mine().unpacked_for_good);
    app.local().insert(&new, app.cost_us(&new));
    new
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn learns_what_compresses() {
        for compress_method in [PackMethod::Lz4, PackMethod::Zstd] {
            learns(&config::Cache { compress_method, ..Default::default() });
        }
    }
    fn learns(c: &config::Cache) {
        let (rows, s) = (Bytes::from("id 1 name customer state paid ".repeat(100)), Shrink::default());
        let p = pack(&s, &rows, c).unwrap();
        assert!(p.len() < rows.len() / 4 && unpack(&p, rows.len()) == rows);
        assert!((0..100).all(|_| pack(&s, &rows, c).is_some()));
        // Noise: tried again only now and then.
        let mut noise = vec![0; 3000];
        aws_lc_rs::rand::fill(&mut noise).unwrap();
        let (noise, s) = (Bytes::from(noise), Shrink::default());
        assert!(pack(&s, &noise, c).is_none() && s.to.get().unwrap() > 0.9);
        let tries = (0..500).filter(|_| s.promising(c.compress_min_saving, c.compress_retry)).count();
        assert_eq!(tries, 10);
        // The data has changed: found out after a while.
        let found = (0..2000).position(|_| pack(&s, &rows, c).is_some() && s.promising(0.25, u32::MAX)).unwrap();
        assert!(found < 500, "{found}");
    }
}
