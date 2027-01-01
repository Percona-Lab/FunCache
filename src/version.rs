//! Which build this is. `27.1.5` is the fifth release of January 2027; `27.1.5-dev` is a build on the way to it.

pub const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), env!("FUNCACHE_SUFFIX"));
/// Hash of the source tree: `git log --format='%h %T'` finds the commit.
pub const TREE: &str = env!("FUNCACHE_TREE");
/// Of what proxies and cache nodes keep in FoundationDB. Higher when a version before could not read it any more.
pub const STATE: u16 = 1;
/// The version of the interface to FoundationDB, which the client library has to support.
pub const FDB_API: u16 = 740;

/// `funcache --version --json`
pub fn json() -> serde_json::Value {
    let fdb = cfg!(feature = "fdb");
    serde_json::json!({
        "version": VERSION, "tree": TREE, "wire": crate::shared::wire::VERSION, "state": STATE,
        "fdb_client": crate::cache::fdb::library_version(), "fdb_api": fdb.then_some(FDB_API),
        "protocols": ["mysql", "postgresql", "mongodb"],
    })
}
pub const FULL: &str =
    concat!(env!("CARGO_PKG_VERSION"), env!("FUNCACHE_SUFFIX"), " (tree ", env!("FUNCACHE_TREE"), ")");
