//! The version of this build: a release, or a development build on the way to the next one, and the hash of the source
//! tree that it was made from.
use std::{env, path::Path, process::Command};

fn git(args: &[&str]) -> Option<String> {
    let o = Command::new("git").args(args).output().ok().filter(|o| o.status.success())?;
    Some(String::from_utf8(o.stdout).ok()?.trim().to_string())
}

fn main() {
    println!("cargo:rerun-if-env-changed=FUNCACHE_RELEASE");
    println!("cargo:rerun-if-env-changed=FUNCACHE_TREE");
    println!("cargo:rerun-if-changed=build.rs");
    // `logs/HEAD` changes with each commit. What does not exist would make every build start over.
    for f in [".tree", ".git/HEAD", ".git/logs/HEAD"] {
        if Path::new(f).exists() {
            println!("cargo:rerun-if-changed={f}");
        }
    }
    // GitHub fills in this file when it packs the source.
    let packed = || std::fs::read_to_string(".tree").ok().filter(|t| !t.contains('$')).map(|t| t.trim().to_string());
    let from_git = || {
        // Not the repository of another project around this one.
        Path::new(".git").exists().then_some(())?;
        let changed = git(&["status", "--porcelain", "--untracked-files=no"])?;
        Some(git(&["rev-parse", "HEAD^{tree}"])? + if changed.is_empty() { "" } else { " with changes" })
    };
    let given = || env::var("FUNCACHE_TREE").ok().filter(|t| !t.is_empty());
    let tree = given().or_else(packed).or_else(from_git).unwrap_or("unknown".into());
    let release = env::var("FUNCACHE_RELEASE").is_ok_and(|r| r == "1");
    assert!(!release || tree.len() == 40, "a release needs to know its source: {tree}");
    println!("cargo:rustc-env=FUNCACHE_TREE={tree}");
    println!("cargo:rustc-env=FUNCACHE_SUFFIX={}", if release { "" } else { "-dev" });
}
