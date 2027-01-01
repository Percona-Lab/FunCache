//! Which build this is. `27.1.5` is the fifth release of January 2027; `27.1.5-dev` is a build on the way to it.

pub const VERSION: &str = concat!(env!("CARGO_PKG_VERSION"), env!("FUNCACHE_SUFFIX"));
/// Hash of the source tree: `git log --format='%h %T'` finds the commit.
pub const TREE: &str = env!("FUNCACHE_TREE");
pub const FULL: &str =
    concat!(env!("CARGO_PKG_VERSION"), env!("FUNCACHE_SUFFIX"), " (tree ", env!("FUNCACHE_TREE"), ")");
